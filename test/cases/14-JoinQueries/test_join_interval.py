# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

from new_test_framework.utils import tdLog, tdSql, sc, clusterComCheck, etool
import time

class TestJoinInterval:

    def prepare_data(self):
        tdSql.execute("drop database if exists test;")
        
        etool.benchMark(command ="-t 2 -n 1000000 -b int,float,nchar -y")
        
        while True:
            tdSql.query("select ts from test.d0;")
            num1 = tdSql.queryRows
            tdSql.query("select ts from test.d1;")
            num2 = tdSql.queryRows
            if num1 == 1000000 and num2 == 1000000:
                break
            tdLog.info(f"waiting for data ready, d0: {num1}, d1: {num2}")
            time.sleep(1)

    def ts5803(self):           
        tdSql.query("select d0.ts,d0.c1,d0.c2 from test.d0 join test.d1 on d0.ts=d1.ts;")
        num1 = tdSql.queryRows
        
        tdSql.query("select d0.ts,d0.c1,d0.c2 from test.d0 join test.d1 on d0.ts=d1.ts limit 1000000;")
        tdSql.checkRows(num1)
        
        tdSql.query("select d0.ts from test.d0 join test.d1 on d0.ts=d1.ts limit 1000000;")
        tdSql.checkRows(num1)
        
        tdSql.query("select d0.ts,d0.c1,d0.c2 from test.d0 left join test.d1 on d0.ts=d1.ts;")
        num1 = tdSql.queryRows
        
        tdSql.query("select d0.ts,d0.c1,d0.c2 from test.d0 left join test.d1 on d0.ts=d1.ts limit 1000000;")
        tdSql.checkRows(num1)
        
        tdSql.query("select d0.ts from test.d0 left join test.d1 on d0.ts=d1.ts limit 1000000;")
        tdSql.checkRows(num1)

    def check_window_ticks(self, source, window, start, end, ticks):
        tdSql.checkResultsByArray(
            "select cast(_wstart as bigint), cast(_wend as bigint), "
            "_wduration, count(*), cast(_wstart + 1s as bigint), "
            f"cast(_wend + 1s as bigint) from {source} {window}",
            [(start, end, end - start, 2, start + ticks, end + ticks)],
            retry=1,
        )

    def check_join_interval_ranges(self, base):
        start = (base + 3000) * 1000
        tdSql.execute("create table join_window_us.late(ts timestamp, v int)")
        tdSql.execute(f"insert into join_window_us.late values({start}, 1)")
        tdSql.execute("create table join_window_ms.early(ts timestamp, v int)")
        tdSql.execute(f"insert into join_window_ms.early values({base}, 1)")
        left = f"a.ts >= {start} and a.ts < {start + 2000000}"
        right = f"b.ts >= {base} and b.ts < {base + 2000}"
        fill = "interval(1s) fill(value, 0) limit 4"
        for join in (
            "join join_window_ms.early b on a.v = b.v",
            "left asof join join_window_ms.early b on a.ts >= b.ts",
            "join join_window_ms.early b on "
            "timetruncate(a.ts, 1m) = timetruncate(b.ts, 1m)",
        ):
            sql = ("select cast(_wstart as bigint), count(*) "
                   f"from join_window_us.late a {join} where ")
            tdSql.checkResultsByArray(
                f"{sql}{right} and {left} {fill}",
                [(start, 1), (start + 1000000, 0)], retry=1,
            )
            tdSql.error(f"{sql}{right} {fill}", expectedErrno=0x263B)

        tdSql.checkResultsByArray(
            "select cast(_wstart as bigint), count(*) "
            "from join_window_us.t a join join_window_ns.t b on a.ts=b.ts "
            "join join_window_ms.t c on c.ts=b.ts "
            f"where c.ts >= {base} and c.ts < {base + 2000} {fill}",
            [(base * 1000, 2), ((base + 1000) * 1000, 0)], retry=1,
        )

    def do_join_window_precision(self):
        from taos.cinterface import taos_fetch_fields_e

        base = 1767225600000
        scales = {"ms": 1, "us": 1000, "ns": 1000000}
        try:
            for precision, scale in scales.items():
                db = f"join_window_{precision}"
                tdSql.execute(f"drop database if exists {db}")
                tdSql.execute(
                    f"create database {db} vgroups 1 precision '{precision}'"
                )
                tdSql.execute(f"create table {db}.t(ts timestamp, v int)")
                tdSql.execute(
                    f"insert into {db}.t values"
                    f"({(base + 123) * scale}, 1)({(base + 623) * scale}, 2)"
                )

            for left, left_scale in scales.items():
                for right, right_scale in scales.items():
                    source = (f"join_window_{left}.t a join "
                              f"join_window_{right}.t b on a.ts = b.ts")
                    keys = (("a", left_scale), ("b", right_scale))
                    for alias, scale in keys:
                        self.check_window_ticks(
                            source, f"session({alias}.ts, 1s)",
                            (base + 123) * scale, (base + 623) * scale,
                            1000 * scale,
                        )
                    self.check_window_ticks(
                        source, "interval(1s)", base * left_scale,
                        (base + 1000) * left_scale, 1000 * left_scale,
                    )
                    for lower, upper in ((keys[1], keys[1]), keys, keys[::-1]):
                        low = f"{lower[0]}.ts >= {base * lower[1]}"
                        high = f"{upper[0]}.ts < {(base + 2000) * upper[1]}"
                        tdSql.checkResultsByArray(
                            "select cast(_wstart as bigint), count(*) "
                            f"from {source} where {low} and {high} "
                            "interval(1s) fill(value, 0) limit 4",
                            [(base * left_scale, 2),
                             ((base + 1000) * left_scale, 0)], retry=1,
                        )

            self.check_join_interval_ranges(base)
            source = "join_window_us.t a join join_window_ms.t b on a.ts=b.ts"
            start = base * 1000
            for bounds in (
                f"{base} <= b.ts and {base + 2000} > b.ts",
                "b.ts >= '2026-01-01T00:00:00Z' "
                "and b.ts < '2026-01-01T00:00:02Z'",
            ):
                tdSql.checkResultsByArray(
                    f"select cast(_wstart as bigint), count(*) from {source} "
                    f"where {bounds} interval(1s) fill(value, 0) limit 4",
                    [(start, 2), (start + 1000000, 0)], retry=1,
                )
            tdSql.checkResultsByArray(
                "select cast(_qstart + 1s as bigint), "
                "cast(_qend + 1s as bigint), _qduration, count(*) "
                f"from {source} where b.ts >= {base} and b.ts < {base + 2000} "
                "interval(1s) limit 4",
                [(start + 1000000, start + 2999999, 2000000, 2)], retry=1,
            )
            self.check_window_ticks(
                source, "interval(1s, 500u)", start + 500, start + 1000500,
                1000000,
            )
            tdSql.checkResultsByArray(
                f"select cast(_wstart as bigint), count(*) from {source} "
                "interval(1s) sliding(500a) order by _wstart",
                [(start - 500000, 1), (start, 2), (start + 500000, 1)],
                retry=1,
            )
            select = f"select _wstart ws, _wend we, count(*) n from {source}"
            fine = f"{select} session(a.ts, 1s)"
            coarse = f"{select} session(b.ts, 1s)"
            for sql in (fine, f"{coarse} union {fine}"):
                tdSql.cursor.execute(sql)
                fields = taos_fetch_fields_e(tdSql.cursor._result)
                assert fields[0].precision == fields[1].precision == 1
                tdSql.checkResultsByArray(
                    "select cast(ws + 1s as bigint), cast(we + 1s as bigint) "
                    f"from ({sql}) q",
                    [(start + 1123000, start + 1623000)], retry=1,
                )
        finally:
            for precision in scales:
                db = f"join_window_{precision}"
                tdSql.execute(f"drop database if exists {db}")

    def test_join_window_precision(self):
        """Use the window timestamp's precision after a JOIN.

        Check SESSION on both inputs and INTERVAL on the implicit key.
        Verify boundaries, durations and timestamp arithmetic for each pair
        of ms, us and ns inputs. Check offsets, sliding, aliases and UNION.
        Verify FILL bounds from either input and from both inputs together.
        Separate unrelated time ranges in ordinary and ASOF joins.

        Catalog:
            - Query:Join

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: https://project.feishu.cn/taosdata_td/defect/detail/7217013616

        History:
            - 2026-12-23 Tony Zhang Covered mixed-precision JOIN windows
        """
        self.do_join_window_precision()

    def test_join_interval(self):
        """Join interval

        1.Create database d1 and d2
        2.Create table t1 in d1 with tags and t1 in d2 without tags
        3.Insert data into d1.t1 with different tag values
        4.Insert data into d2.t1 with same timestamps as d1.t1
        5.Join query between d1.t1 and d2.t1 with interval(1a)
        6. Check the result of join correctly
        7. Jira TS-5803

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-5-7 Simon Guan migrated from tsim/query/join_interval.sim
            - 2025-12-19 Alex Duan Migrated from uncatalog/system-test/2-query/test_large_data.py

        """

        tdLog.info(f"======== step create databases")
        tdSql.execute(f"create database d1")
        tdSql.execute(f"create database d2")
        tdSql.execute(f"create table d1.t1(ts timestamp, i int) tags(t int);")
        tdSql.execute(f"create table d2.t1(ts timestamp, i int);")
        tdSql.execute(
            f"insert into d1.t11 using d1.t1 tags(1) values(1500000000000, 0)(1500000000001, 1)(1500000000002,2)(1500000000003,3)(1500000000004,4)"
        )
        tdSql.execute(
            f"insert into d1.t12 using d1.t1 tags(2) values(1500000000000, 0)(1500000000001, 1)(1500000000002,2)(1500000000003,3)(1500000000004,4)"
        )
        tdSql.execute(
            f"insert into d1.t13 using d1.t1 tags(3) values(1500000000000, 0)(1500000000001, 1)(1500000000002,2)(1500000000003,3)(1500000000004,4)"
        )
        tdSql.execute(
            f"insert into d2.t1 values(1500000000000,0)(1500000000001,1)(1500000000002,2)"
        )

        tdSql.query(
            f"select _wstart,_wend,count((a.ts)),count(b.ts) from d1.t1 a, d2.t1 b where a.ts is not null and a.ts = b.ts  interval(1a) ;"
        )
        tdSql.checkData(0, 2, 3)

        tdSql.checkData(0, 3, 3)

        tdSql.checkData(1, 2, 3)

        tdSql.checkData(1, 3, 3)

        tdSql.checkData(2, 2, 3)

        tdSql.checkData(2, 3, 3)
        
        # ts 5803
        self.prepare_data()
        self.ts5803()        

# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0-or-later"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
# FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import threading
import time

from new_test_framework.utils import tdLog, tdSql, tdCom


class TestTagIndexOperatorsStability:
    DB = "idx_ops_stable"
    DB_CONC = "idx_ops_conc"
    DB_DEEP = "idx_ops_deep"

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def teardown_class(cls):
        for db in (cls.DB, cls.DB_CONC, cls.DB_DEEP):
            try:
                tdSql.execute(f"drop database if exists {db}")
            except Exception:
                pass

    @staticmethod
    def _count(sql, expected):
        tdSql.query(sql)
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expected)

    @staticmethod
    def _assert_tag_index(sql, expected=True, timeout=60.0):
        # Index metadata propagation to the planner is asynchronous after CREATE/DROP INDEX.
        deadline = time.time() + timeout
        while True:
            tdSql.query(f"explain verbose true {sql}")
            plan_text = "\n".join(str(tdSql.getData(i, 0)) for i in range(tdSql.queryRows))
            has_tag_index = "Tag Index Filter" in plan_text
            if has_tag_index == expected:
                return
            if time.time() >= deadline:
                raise AssertionError(
                    f"expected Tag Index Filter={expected} for query: {sql}\nplan:\n{plan_text}"
                )
            time.sleep(0.2)

    def test_operator_stability_under_metadata_churn(self):
        """Tag index operators stay consistent under metadata churn

        1. Repeatedly create/insert/drop child tables and SET TAG values, verifying IN, IS NULL,
           range AND and literal-on-left queries against the expected model after each round
        2. Drop and rebuild the tag index mid-way and verify both fallback and indexed paths
        3. Flush the database mid-way and verify the index still answers correctly

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add stability coverage for tag index operators (6554491996)

        """
        db = self.DB
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups 1")
        tdSql.execute(f"use {db}")
        tdSql.execute("create stable st (ts timestamp, v int) tags (a int, b int, c int)")
        tdSql.execute("create index idx_b on st (b)")

        model = {}
        for i in range(20):
            b = i if i % 4 != 0 else None
            tdSql.execute(
                f"create table c{i} using st tags({i}, {b if b is not None else 'null'}, {i})"
            )
            tdSql.execute(f"insert into c{i} values(now, {i})")
            model[f"c{i}"] = {"a": i, "b": b, "c": i}

        def verify():
            cases = [
                ("select count(*) from st where b in (1,2,3)",
                 lambda t: t["b"] in (1, 2, 3)),
                ("select count(*) from st where b is null",
                 lambda t: t["b"] is None),
                ("select count(*) from st where b is not null",
                 lambda t: t["b"] is not None),
                ("select count(*) from st where b >= 2 and b <= 10",
                 lambda t: t["b"] is not None and 2 <= t["b"] <= 10),
                ("select count(*) from st where b = 5",
                 lambda t: t["b"] == 5),
                ("select count(*) from st where 5 = b",
                 lambda t: t["b"] == 5),
                ("select count(*) from st where b in (1,2,3) or b is null",
                 lambda t: t["b"] in (1, 2, 3) or t["b"] is None),
                ("select count(*) from st where b >= 0 and b <= 1000 and c in (1,2,3)",
                 lambda t: t["b"] is not None and 0 <= t["b"] <= 1000 and t["c"] in (1, 2, 3)),
            ]
            for sql, pred in cases:
                expected = sum(1 for t in model.values() if pred(t))
                self._count(sql, expected)

        verify()
        self._assert_tag_index("select count(*) from st where b in (1,2,3)")
        self._assert_tag_index("select count(*) from st where b >= 2 and b <= 10")

        for r in range(8):
            b_new = 200 + r if r % 2 == 0 else None
            tdSql.execute(
                f"create table ch{r} using st tags({200 + r}, {b_new if b_new is not None else 'null'}, {200 + r})"
            )
            tdSql.execute(f"insert into ch{r} values(now, {r})")
            model[f"ch{r}"] = {"a": 200 + r, "b": b_new, "c": 200 + r}

            b_alter = 300 + r if r % 2 == 1 else None
            tdSql.execute(f"alter table c{r} set tag b={b_alter if b_alter is not None else 'null'}")
            model[f"c{r}"]["b"] = b_alter

            drop_name = f"c{10 + r}"
            tdSql.execute(f"drop table {drop_name}")
            del model[drop_name]

            verify()

            if r == 2 or r == 6:
                tdSql.execute(f"flush database {db}")
                verify()
            elif r == 4:
                tdSql.execute("drop index idx_b")
                verify()
                self._assert_tag_index("select count(*) from st where b in (1,2,3)", expected=False)
                tdSql.execute("create index idx_b on st (b)")
                verify()
                self._assert_tag_index("select count(*) from st where b in (1,2,3)", expected=True)

    def test_operator_concurrent_queries_with_ddl(self):
        """Tag index operator queries while metadata DDL runs concurrently

        1. Start two query threads continuously running IN, IS NULL, range AND and literal-on-left queries
        2. Concurrently create/insert/SET TAG/drop child tables outside the queried tag range
        3. Verify every concurrent query keeps the exact expected result and no thread reports an error

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add concurrent stability coverage for tag index operators (6554491996)

        """
        db = self.DB_CONC
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups 1")
        tdSql.execute(f"use {db}")
        tdSql.execute("create stable stc (ts timestamp, v int) tags (a int, b int)")
        tdSql.execute("create index idx_stc_b on stc (b)")
        for i in range(50):
            b = i if i % 10 != 0 else None
            tdSql.execute(
                f"create table c{i} using stc tags({i}, {b if b is not None else 'null'})"
            )
            tdSql.execute(f"insert into c{i} values(now, {i})")

        queries = [
            ("select count(*) from stc where b in (1,3,5)", 3),
            ("select count(*) from stc where b is null", 5),
            ("select count(*) from stc where b >= 10 and b <= 20", 9),
            ("select count(*) from stc where b = 7", 1),
            ("select count(*) from stc where 7 = b", 1),
            ("select count(*) from stc where b in (1,3,5) or b is null", 8),
            ("select count(*) from stc where b >= 1 and b <= 20 and b + 0 >= 0", 18),
            ("select count(*) from stc where (b = 1 and b + 0 >= 0) or b = 3", 2),
        ]

        host = getattr(self, "host", "localhost")
        port = getattr(self, "port", 6030)
        errors = []
        stop = threading.Event()
        ready = [threading.Event(), threading.Event()]
        query_counts = [0, 0]
        writer_rounds = [0]

        def new_conn():
            return tdCom.newTdSql(host=host, port=port)

        def writer():
            conn = None
            try:
                conn = new_conn()
                conn.execute(f"use {db}")
                for idx in range(2):
                    if not ready[idx].wait(15):
                        errors.append(f"writer: querier{idx} did not become ready")
                        return
                for i in range(40):
                    name = f"cw{i}"
                    conn.execute(f"create table {name} using stc tags({1000 + i}, {1000 + i})")
                    conn.execute(f"insert into {name} values(now, {i})")
                    if i == 0:
                        conn.execute(f"alter table {name} set tag b=2000")
                    if i >= 3:
                        conn.execute(f"drop table cw{i - 3}")
                    writer_rounds[0] += 1
                    time.sleep(0.02)
            except Exception as e:
                errors.append(f"writer: {e}")
            finally:
                stop.set()
                if conn is not None:
                    conn.close()

        def querier(idx):
            conn = None
            try:
                conn = new_conn()
                conn.execute(f"use {db}")
                ready[idx].set()
                while not stop.is_set():
                    for sql, expected in queries:
                        conn.query(sql)
                        got = conn.getData(0, 0)
                        if int(got) != expected:
                            errors.append(f"querier{idx}: {sql} got {got}, expected {expected}")
                            stop.set()
                            return
                    query_counts[idx] += 1
                    time.sleep(0.005)
            except Exception as e:
                errors.append(f"querier{idx}: {e}")
                stop.set()
            finally:
                ready[idx].set()
                if conn is not None:
                    conn.close()

        workers = [
            threading.Thread(target=writer, daemon=True),
            threading.Thread(target=querier, args=(0,), daemon=True),
            threading.Thread(target=querier, args=(1,), daemon=True),
        ]
        deadline = time.time() + 60
        try:
            for t in workers:
                t.start()
            for t in workers:
                t.join(timeout=max(0.1, deadline - time.time()))
        finally:
            stop.set()
            for t in workers:
                if t.is_alive():
                    t.join(timeout=5)
        for t in workers:
            if t.is_alive():
                errors.append("worker thread did not finish within 60s")

        assert not errors, f"concurrent stability errors: {errors[:5]}"
        assert writer_rounds[0] == 40, f"writer completed {writer_rounds[0]} rounds"
        assert query_counts[0] >= 5 and query_counts[1] >= 5, (
            f"queriers ran too few concurrent iterations: {query_counts}"
        )
        self._count("select count(*) from stc where b is null", 5)
        self._count("select count(*) from stc where b in (1,3,5)", 3)
        self._count("select count(*) from stc where 7 = b", 1)

    def test_deep_condition_traversal_stability(self):
        """Deep and flat tag condition traversal remains correct and stable

        1. Verify deeply nested AND/OR/NOT conditions with partial-index and fallback branches
           return exact rows and expected EXPLAIN plans
        2. Verify long flat AND/OR lists and mixed unsupported branches stay correct
        3. Repeat the deep conditions, flush the database and re-verify without errors

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add deep condition traversal stability coverage (6554491996)

        """
        db = self.DB_DEEP
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups 1")
        tdSql.execute(f"use {db}")
        tdSql.execute("create stable std (ts timestamp, v int) tags (a int, b int, c varchar(20), u int)")
        tdSql.execute("create index idx_std_b on std(b)")
        tdSql.execute("create index idx_std_c on std(c)")
        for i in range(20):
            b = i if i % 4 != 0 else None
            tdSql.execute(
                f"create table d{i} using std tags({i % 5}, {b if b is not None else 'null'}, 'val{i}', {i})"
            )
            tdSql.execute(f"insert into d{i} values(now, {i})")
        self._assert_tag_index("select count(*) from std where c = 'val0'")
        self._assert_tag_index("select count(*) from std where b = 1")

        deep_partial = "c like 'val%'"
        for _ in range(64):
            deep_partial = f"(a = 1 and ({deep_partial}))"
        deep_or = "a = 4"
        for k in range(64):
            deep_or = f"(a = {k % 4} or ({deep_or}))"
        deep_or_fallback = "u + 0 > 100"
        for _ in range(64):
            deep_or_fallback = f"(a = 1 or ({deep_or_fallback}))"
        deep_and_not = "not (c like 'val1%')"
        for _ in range(64):
            deep_and_not = f"(a = 1 and ({deep_and_not}))"
        long_and = " and ".join(["a >= 0"] * 120)
        long_or = " or ".join(f"a = {k % 5}" for k in range(80))
        mixed_unsupported = " and ".join(
            ["a >= 0"] * 60 + ["case when u > 100 then 1 else 0 end = 1"] + ["a >= 0"] * 60
        )
        checks = [
            ("deep_partial", deep_partial, 4, True),
            ("deep_or", deep_or, 20, True),
            ("deep_or_fallback", deep_or_fallback, 4, False),
            ("deep_and_not", deep_and_not, 1, True),
            ("long_and", long_and, 20, True),
            ("long_or", long_or, 20, True),
            ("mixed_unsupported", mixed_unsupported, 0, True),
        ]
        for name, cond, expected, expected_plan in checks:
            sql = f"select count(*) from std where {cond}"
            self._count(sql, expected)
            self._assert_tag_index(sql, expected=expected_plan)
        for _ in range(10):
            for name, cond, expected, _ in checks:
                self._count(f"select count(*) from std where {cond}", expected)
        tdSql.execute(f"flush database {db}")
        self._count(f"select count(*) from std where {deep_partial}", 4)
        self._count(f"select count(*) from std where {deep_and_not}", 1)
        self._assert_tag_index(f"select count(*) from std where {deep_or_fallback}", expected=False)

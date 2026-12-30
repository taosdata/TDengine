import os
from collections import Counter

from new_test_framework.utils import tdLog, tdSql


class TestJoinHashMemory:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_wide_join_keys(self):
        """Preserve variable-length keys across Hash Join output blocks

        1. Project both keys and payloads for matches and unmatched FULL rows
        2. Keep duplicate counts, NULLs, empty keys and residual predicates
        3. Verify both sides of SEMI and ANTI joins with real matches

        Catalog:
            - Query:Join

        Since: v3.4.4.2

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-16 Tony Zhang Cover mixed-width Hash Join keys
        """
        self.do_wide_joins()

    def do_wide_joins(self):
        tdSql.prepare(dbname="wide_join_keys", vgroups=1, keep=36500)
        # JOIN stores the two-byte length without a NULL flag.
        keys = [None, "", "x" * 13, "x" * 14, "x" * 15, "x" * 1024]
        keys += ["repeat" * 4] * 97
        left = list(enumerate(keys + ["x" * 1023 + "l"]))
        right = list(enumerate(keys + ["x" * 1023 + "r"], 1000))
        for table, rows in (("wl", left), ("wr", right)):
            tdSql.execute(f"create table {table} "
                          "(ts timestamp, v int, k varchar(1024))")
            values = []
            for i, key in rows:
                value = "NULL" if key is None else f"'{key}'"
                values.append(f"({1767225600000 + i}, {i}, {value})")
            tdSql.execute(f"insert into {table} values " + " ".join(values))

        matched = [(i, a, j, b) for i, a in left for j, b in right
                   if a is not None and a == b]
        misses = {}
        for side, rows, idx in (("left", left, 0), ("right", right, 2)):
            ids = {row[idx] for row in matched}
            misses[side] = [row for row in rows if row[0] not in ids]
            alias = "a" if side == "left" else "b"
            columns = f"{alias}.v, {alias}.k"
            hits = [row for row in rows if row[0] in ids]
            self.check_wide_join(side + " semi", columns, hits)
            self.check_wide_join(side + " anti", columns, misses[side])

        columns = "a.v, a.k, b.v, b.k"
        lonly = [row + (None, None) for row in misses["left"]]
        ronly = [(None, None) + row for row in misses["right"]]
        self.check_wide_join("inner", columns, matched)
        self.check_wide_join("left", columns, matched + lonly)
        self.check_wide_join("right", columns, matched + ronly)
        self.check_wide_join("full", columns, matched + lonly + ronly)
        self.check_wide_join("inner", columns,
                             [row for row in matched if row[0] + 1000 < row[2]],
                             " and a.v + 1000 < b.v")
        print("wide hash joins ............................. [ passed ]")

    def check_wide_join(self, kind, columns, expected, residual=""):
        sql = (f"select /*+ hash_join() */ {columns} from wl a "
               f"{kind} join wr b on a.k = b.k{residual}")
        self.assert_hash_plan(sql)
        tdSql.query(sql)
        tdSql.checkRows(len(expected))
        tdSql.checkEqual(Counter(tdSql.queryResult), Counter(expected))

    def test_join_hash_memory_safety(self):
        """Exercise Hash Join correctness with a CI-sized data set under sanitizers.

        The CI wrapper is responsible for ASAN/LSAN failure detection. This case
        keeps the workload deterministic and verifies both plan selection and
        exact results for unique, repeated, composite, and full-join keys.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci,integration

        Jira: TD-29941

        History:
            - 2026-07-15 Added Hash Join memory profile test plan runner.
            - 2026-09-17 Converted to a CI memory-safety and correctness stress test.
        """

        rows = max(1, int(os.environ.get("HJ_MEM_ROWS", "100000")))
        duplicate_mod = max(1, int(os.environ.get("HJ_MEM_DUP_MOD", "1000")))

        tdSql.prepare(dbname="hj_mem", precision="ms")
        self.prepare_tables(rows, duplicate_mod)

        cases = [
            (
                "unique integer key inner join",
                "SELECT /*+ JOIN_ALGO(HASH) */ COUNT(*) "
                "FROM l_mem l JOIN r_mem r ON l.unique_k = r.unique_k",
                rows,
            ),
            (
                "repeated integer key inner join",
                "SELECT /*+ JOIN_ALGO(HASH) */ COUNT(*) "
                "FROM l_mem l JOIN r_mem r ON l.repeated_k = r.repeated_k",
                self.expected_repeated_count(rows, duplicate_mod),
            ),
            (
                "composite key inner join",
                "SELECT /*+ JOIN_ALGO(HASH) */ COUNT(*) FROM l_mem l JOIN r_mem r "
                "ON l.repeated_k = r.repeated_k AND l.k2 = r.k2",
                rows,
            ),
            (
                "repeated integer key full join",
                "SELECT /*+ JOIN_ALGO(HASH) */ COUNT(*) FROM l_mem l FULL JOIN r_mem r "
                "ON l.repeated_k = r.repeated_k",
                self.expected_repeated_count(rows, duplicate_mod),
            ),
        ]

        for name, sql, expected in cases:
            self.assert_hash_plan(sql)
            tdSql.query(sql)
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, expected)
            tdLog.info(f"{name}: verified {expected} rows")

    def prepare_tables(self, rows, duplicate_mod):
        tdSql.execute(
            "CREATE TABLE l_mem("
            "ts TIMESTAMP, unique_k INT, repeated_k INT, k2 BINARY(32), "
            "v DOUBLE, payload BINARY(256))"
        )
        tdSql.execute(
            "CREATE TABLE r_mem("
            "ts TIMESTAMP, unique_k INT, repeated_k INT, k2 BINARY(32), "
            "v DOUBLE, payload BINARY(256))"
        )
        self.insert_rows("l_mem", rows, duplicate_mod, 1704067200000, 1.0)
        self.insert_rows("r_mem", rows, duplicate_mod, 1704067200000, 2.0)

    def insert_rows(self, table, rows, duplicate_mod, base_ts, base_value, batch_size=500):
        for start in range(0, rows, batch_size):
            values = []
            end = min(start + batch_size, rows)
            for i in range(start, end):
                repeated_key = i % duplicate_mod
                key2 = f"k2_{i:08d}"
                payload = f"payload_{table}_{i:08d}"
                values.append(
                    f"({base_ts + i}, {i}, {repeated_key}, '{key2}', "
                    f"{base_value + i}, '{payload}')"
                )
            tdSql.execute(f"INSERT INTO {table} VALUES" + "".join(values))

    def assert_hash_plan(self, sql):
        tdSql.query("EXPLAIN VERBOSE TRUE " + sql)
        text = "\n".join(row[0] for row in tdSql.queryResult)
        if "algo=Hash" not in text:
            tdLog.exit(f"query did not use Hash Join plan: {text}")

    def expected_repeated_count(self, rows, duplicate_mod):
        effective_mod = min(rows, duplicate_mod)
        base = rows // effective_mod
        remainder = rows % effective_mod
        return remainder * (base + 1) ** 2 + (effective_mod - remainder) * base**2

# Copyright (c) 2026 TAOS Data, Inc.
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Exhaustive manual PARA_CONTROL parameter/function matrix.  Every top-level
# parameter value, every operator rule spelling and every rule option is run
# against a real query and compared field by field with the exact serial result.

import math
from collections import Counter

import parallel_feature_common as fx
from new_test_framework.utils import tdLog, tdSql


TOP_DIMS = [
    "auto", "table", "group", "time", "duration", "fileset", "file_set",
    "block_range", "storage", "data_source", "datasource", "column", "tag",
    "uid", "tbname", "key_hash", "key_range", "tag_value", "tag_index",
    "partition_output",
]
RULE_DIMS = [
    "table", "group", "time", "key_hash", "key_range", "tag_value",
    "tag_index", "block_range", "storage", "data_source", "partition_output",
    "file_set", "duration", "column", "tag", "uid", "tbname",
]
METHODS = ["range", "hash", "metadata"]
OUTPUTS = ["none", "keep", "static_route", "group_hash"]
FETCHES = ["single", "concurrent", "ordered"]
NS = [1, 2, 3, 8, 64]


class TestPq19ManualHintMatrix:
    @classmethod
    def setup_class(cls):
        cls.saved_auto = fx.pq.first_variable_value("queryParaAutoEnable")
        fx.pq.alter_local("queryParaAutoEnable", "0")
        fx.setup_hint_db(fx.HINT_DB)

    @classmethod
    def teardown_class(cls):
        fx.pq.restore_local("queryParaAutoEnable", cls.saved_auto)
        fx.teardown_db(fx.HINT_DB)

    @staticmethod
    def _run_hint(label, sql, rules="", *, dim="table", method="range",
                  n=4, output="keep", fetch="concurrent", enabled=True,
                  force=False, adjust=False, force_downstream=False,
                  join=False, expected=None, ordered=True):
        hinted = fx.make_manual_hint(
            sql, rules, dim=dim, method=method, n=n, output=output,
            fetch=fetch, enabled=enabled, force=force, adjust=adjust,
            force_downstream=force_downstream, join=join)
        rows = fx.fetch(hinted)
        fx.assert_same_rows(label, rows, expected, ordered)
        return hinted

    @staticmethod
    def _make_oracles():
        start, end = 100, 300
        rows = fx.rows_in_range(start, end)
        ts_lo = fx.BASE_TS + start * 1000
        ts_hi = fx.BASE_TS + end * 1000
        range_sql = f"WHERE ts >= {ts_lo} AND ts < {ts_hi}"
        q = {}

        # scan
        q["scan"] = (
            f"SELECT id, k, v FROM t {range_sql}",
            [(rid, k, v) for ts, rid, k, v in rows],
            "scan", False)
        # aggregate
        non_null_v = [v for ts, rid, k, v in rows if v is not None]
        non_null_k = [k for ts, rid, k, v in rows if k is not None]
        q["aggregate"] = (
            "SELECT COUNT(*), SUM(CAST(v * 1000 AS BIGINT)), SUM(id), MAX(id), MIN(k) "
            f"FROM t {range_sql}",
            [(len(rows), sum(int(v * 1000) for v in non_null_v),
              sum(rid for ts, rid, k, v in rows), max(rid for ts, rid, k, v in rows),
              min(non_null_k) if non_null_k else None)],
            "aggregate", True)
        # group by
        groups = {}
        for ts, rid, k, v in rows:
            groups.setdefault(k, 0)
            groups[k] += 1
        group_expected = [(k, cnt) for k, cnt in groups.items()]
        q["group"] = (
            f"SELECT k, COUNT(*) FROM t {range_sql} GROUP BY k",
            group_expected, "group", False)
        # sort
        q["sort"] = (
            f"SELECT id, k, v FROM t {range_sql} ORDER BY id",
            [(rid, k, v) for ts, rid, k, v in rows],
            "sort", True)
        # distinct
        distinct_k = len({k for ts, rid, k, v in rows if k is not None})
        distinct_v = len({v for ts, rid, k, v in rows if v is not None})
        q["distinct"] = (
            f"SELECT COUNT(DISTINCT k), COUNT(DISTINCT v) FROM t {range_sql}",
            [(distinct_k, distinct_v)],
            "distinct", True)
        # interval
        interval = {}
        for ts, rid, k, v in rows:
            w = ts - (ts % 10000)
            interval[w] = interval.get(w, 0) + 1
        interval_expected = [(w, cnt) for w, cnt in interval.items()]
        q["interval"] = (
            f"SELECT CAST(_wstart AS BIGINT), COUNT(*) FROM t {range_sql} INTERVAL(10s)",
            interval_expected, "interval", True)
        # window (session) - all rows are 1s apart so a 2s session gap keeps one window
        q["window"] = (
            f"SELECT CAST(_wstart AS BIGINT), COUNT(*) FROM t {range_sql} SESSION(ts, 2s)",
            [(ts_lo, len(rows))], "window", True)
        # join
        sum_ids = sum(rid for ts, rid, k, v in rows)
        q["join"] = (
            "SELECT COUNT(*), SUM(a.id), SUM(b.id) FROM t a JOIN t b ON a.ts = b.ts "
            f"WHERE a.ts >= {ts_lo} AND a.ts < {ts_hi} "
            f"AND b.ts >= {ts_lo} AND b.ts < {ts_hi}",
            [(len(rows), sum_ids, sum_ids)], "join", True)
        # exchange (grouped aggregate stage with an exchange)
        q["exchange"] = (
            f"SELECT k, COUNT(*) FROM t {range_sql} GROUP BY k",
            group_expected, "exchange", False)
        # local merge (super-table scan merge)
        q["local_merge"] = (
            "SELECT COUNT(*) FROM st",
            [(len(fx.ST_ROWS_DATA),)], "local_merge", True)
        # partition
        q["partition"] = (
            f"SELECT k, COUNT(*) FROM (SELECT ts, k FROM t {range_sql}) PARTITION BY k",
            group_expected, "partition", False)
        # Temporal / theta join manual-hint shapes (result rows checked too)
        q["asof"] = (
            "SELECT COUNT(*), COUNT(b.id), SUM(b.id) FROM t a LEFT ASOF JOIN t b "
            "ON a.ts > b.ts "
            f"WHERE a.ts >= {ts_lo} AND a.ts < {ts_hi} "
            f"AND b.ts >= {ts_lo} AND b.ts < {ts_hi}",
            [(len(rows) - 1, len(rows) - 1,
              sum(rid for ts, rid, k, v in rows[:-1]))],
            "join", True)
        return q

    def _verify_baseline(self, base):
        rows = fx.fetch(base[0])
        fx.assert_same_rows("baseline", rows, base[1], base[3])
        assert base[1], "baseline must not be empty"
        return base[1]

    def test_top_level_parameters(self):
        """Every top-level PARA_CONTROL parameter value keeps result correctness.

        Check every top-level PARA_CONTROL parameter value across query shapes and dimensions against the baseline oracle.

        Since: v3.5.0.0
        """
        oracles = self._make_oracles()
        queries = ["aggregate", "group", "sort", "join", "interval"]
        bases = {name: self._verify_baseline(oracles[name]) for name in queries}
        total = 0

        def run(label, name, **kwargs):
            nonlocal total
            sql, expected, rule_op, ordered = oracles[name]
            # Use the statement's operator spelling in the rule by default; top-level
            # parameters are applied on top of that rule.
            rules = kwargs.pop("rules", f"{rule_op}(all, 4, table, range)")
            self._run_hint(
                f"{label}-{name}", sql, rules, expected=bases[name],
                ordered=ordered, **kwargs)
            total += 1

        for name in queries:
            # All top-level dimension spellings (including legacy and compound names).
            for dim in TOP_DIMS:
                run(f"top-dim-{dim}", name, dim=dim, rules="")
            for method in METHODS:
                run(f"top-method-{method}", name, dim="table", method=method)
            for output in OUTPUTS:
                run(f"top-output-{output}", name, dim="table", output=output)
            for fetch in FETCHES:
                run(f"top-fetch-{fetch}", name, dim="table", fetch=fetch)
            for n in NS:
                run(f"top-n-{n}", name, dim="table", n=n)
            for enabled in (True, False):
                run(f"top-enabled-{enabled}", name, dim="table", enabled=enabled)
            for force in (True, False):
                run(f"top-force-{force}", name, dim="table", force=force)
            for adjust in (True, False):
                run(f"top-adjust-{adjust}", name, dim="table", adjust=adjust)
            for downstream in (True, False):
                run(f"top-downstream-{downstream}", name, dim="table",
                    force_downstream=downstream)
            # Combined non-default profile.
            run("top-combined", name, dim="time", method="hash", n=8,
                output="static_route", fetch="ordered", force=True, adjust=True,
                force_downstream=True)
        assert total >= 200

    def test_all_operator_rules_and_parameters(self):
        """Every operator rule spelling and every rule parameter/option is verified.

        Check every operator rule spelling and each rule parameter and option against the baseline oracle results.

        Since: v3.5.0.0
        """
        oracles = self._make_oracles()
        rules = {
            "scan": "scan",
            "aggregate": "aggregate",
            "group": "aggregate",
            "sort": "sort",
            "distinct": "distinct",
            "interval": "interval",
            "window": "window",
            "join": "join",
            "exchange": "exchange",
            "local_merge": "local_merge",
            "partition": "partition",
            "asof": "join",
        }
        # Each operator owns a distinct SQL family; verify all operator rules against
        # the matching baseline oracle first.
        bases = {name: self._verify_baseline(oracles[name]) for name in oracles}
        total = 0

        for name, rule_op in rules.items():
            sql, expected, _, ordered = oracles[name]
            join_hint = name in ("join", "asof")

            def run(label, rule, **params):
                nonlocal total
                self._run_hint(
                    f"{rule_op}-{label}", sql, rule, expected=bases[name],
                    ordered=ordered, join=join_hint, **params)
                total += 1

            # Rule target forms and minimal one-argument rule.
            run("min-all", f"{rule_op}(all)")
            run("target-ord1", f"{rule_op}((1), 4, table, range)")
            run("target-list", f"{rule_op}((1, 2), 4, table, range)")
            # Rule N values.
            for n in NS:
                run(f"n{n}", f"{rule_op}(all, {n}, table, range)")
            # All rule dimension spellings.
            for dim in RULE_DIMS:
                run(f"dim-{dim}", f"{rule_op}(all, 4, {dim}, range)")
            # Methods.
            for method in METHODS:
                run(f"method-{method}", f"{rule_op}(all, 4, table, {method})")
            # Rule output modes (including value-range key_range).
            for out in OUTPUTS + ["key_range"]:
                run(f"out-{out}",
                    f"{rule_op}(all, 4, table, range, {out})")
            # Fetch modes (first trailing positional argument).
            for fetch in FETCHES:
                run(f"fetch-{fetch}",
                    f"{rule_op}(all, 4, table, range, keep, {fetch})")
            # allowAdjust and split flags (trailing positional argument slots).
            for adjust in ("true", "false"):
                run(f"adjust-{adjust}",
                    f"{rule_op}(all, 4, table, range, keep, concurrent, {adjust})")
            for split in ("true", "false"):
                run(f"split-{split}",
                    f"{rule_op}(all, 4, table, range, keep, concurrent, false, {split})")
            # Generic option text (lo/hi and explicit bounds).  Use a wide domain and
            # boundaries outside this data set's key values to isolate option parsing.
            run("opt-lo-hi",
                f"{rule_op}(all, 8, table, range, keep, 'lo=0;hi=9999')")
            run("opt-bounds",
                f"{rule_op}(all, 4, table, range, keep, 'bounds=100,200,300')")
            # Combined rule + top-level profile.
            run("combined", f"{rule_op}(all, 8, time, hash, keep, ordered, true)",
                dim="time", method="hash", n=8, output="keep", fetch="ordered",
                adjust=True)

        # Spot check manual hints with every top-level profile on the temporal ASOF
        # join shape, whose parallel time-partition/carry path is the newest rewrite.
        sql, expected, _, ordered = oracles["asof"]
        for method in METHODS:
            for out in OUTPUTS:
                for fetch in FETCHES:
                    hinted = fx.make_manual_hint(
                        sql, "aggregate(all, 4, time, range), join(all, 4, time, range)",
                        dim="time", method=method, n=4, output=out, fetch=fetch)
                    fx.assert_same_rows(
                        f"asof-profile-{method}-{out}-{fetch}",
                        fx.fetch(hinted), expected, ordered)
                    total += 1
        assert total >= 400

# Copyright (c) 2026 TAOS Data, Inc.
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Correctness tests for the recent parallel join / temporal / theta / dense
# aggregate / multi-stage features.  Every case compares the parallel result
# (auto or manual PARA_CONTROL) with an independently computed Python oracle and
# with the serial baseline where useful.

import math

import parallel_feature_common as fx
from new_test_framework.utils import tdLog, tdSql


def _sum_optional(values):
    vals = [v for v in values if v is not None]
    return sum(vals) if vals else None


class TestPq18JoinFeatures:
    @classmethod
    def setup_class(cls):
        cls.saved_auto = fx.pq.first_variable_value("queryParaAutoEnable")
        fx.pq.alter_local("queryParaAutoEnable", "0")
        fx.setup_feature_db(fx.FEATURE_DB)

    @classmethod
    def teardown_class(cls):
        fx.pq.restore_local("queryParaAutoEnable", cls.saved_auto)
        fx.teardown_db(fx.FEATURE_DB)

    def _run_modes(self, label, sql_plain, expected, ordered=True):
        with fx.auto_parallel(False):
            fx.assert_query_matches(f"{label} serial", sql_plain, expected, ordered)
        with fx.auto_parallel(True):
            fx.assert_query_matches(f"{label} auto", sql_plain, expected, ordered)
        return expected

    def test_time_partitioned_join_all_types(self):
        """Time-partitioned self joins produce exact results for every join type.

        Check that inner, left, right, full, semi and anti self joins over a time-partitioned supertable match the serial baseline and the Python oracle under manual hints and auto-parallel mode.

        Since: v3.5.0.0
        """
        start, end = 100, 500
        rows = fx.rows_in_range(start, end)
        n = len(rows)
        matched = [row for row in rows if row[2] is not None]
        unmatched = [row for row in rows if row[2] is None]
        matched_n = len(matched)
        unmatched_n = len(unmatched)
        all_sum = sum(row[1] for row in rows)
        matched_sum = _sum_optional(row[1] for row in matched)
        unmatched_sum = _sum_optional(row[1] for row in unmatched)
        # Restrict both inputs inside derived tables: a WHERE on the nullable-extended side
        # after the join would legitimately turn outer joins into inner joins.
        base = (f"SELECT ts, id, k FROM t WHERE ts >= {fx.BASE_TS + start * 1000} "
                f"AND ts < {fx.BASE_TS + end * 1000}")
        rules = "aggregate(all, 4, time, range), join(all, 4, time, range)"

        cases = [
            ("inner", "JOIN",
             [(matched_n, matched_n, matched_n, matched_sum, matched_sum)]),
            ("left", "LEFT JOIN",
             [(n, n, matched_n, all_sum, matched_sum)]),
            ("right", "RIGHT JOIN",
             [(n, matched_n, n, matched_sum, all_sum)]),
            ("full", "FULL JOIN",
             [(matched_n + 2 * unmatched_n, n, n, all_sum, all_sum)]),
        ]
        for name, join_kw, expected in cases:
            sql = (f"SELECT COUNT(*), COUNT(a.id), COUNT(b.id), SUM(a.id), SUM(b.id) "
                   f"FROM ({base}) a {join_kw} ({base}) b "
                   "ON a.ts = b.ts AND a.k = b.k")
            hinted = fx.make_manual_hint(
                sql, rules, dim="time", n=4, output="keep", fetch="concurrent")
            with fx.auto_parallel(False):
                fx.assert_query_matches(f"{name} serial", sql, expected)
                fx.assert_query_matches(f"{name} hint merge", hinted, expected)
                fx.assert_plan_parallel(f"{name} hint merge plan", hinted)
            hash_hinted = fx.make_manual_hint(
                sql, rules, dim="time", n=4, output="keep",
                fetch="concurrent", join=True)
            with fx.auto_parallel(False):
                fx.assert_query_matches(f"{name} hint hash", hash_hinted, expected)
                fx.assert_plan_parallel(f"{name} hint hash plan", hash_hinted)
            with fx.auto_parallel(True):
                fx.assert_query_matches(f"{name} auto", sql, expected)

        semi_sql = (
            "SELECT COUNT(*), SUM(a.id) FROM "
            f"({base}) a LEFT SEMI JOIN ({base}) b ON a.ts = b.ts AND a.k = b.k")
        anti_sql = (
            "SELECT COUNT(*), SUM(a.id) FROM "
            f"({base}) a LEFT ANTI JOIN ({base}) b ON a.ts = b.ts AND a.k = b.k")
        for name, sql, expected in (
            ("semi", semi_sql, [(matched_n, matched_sum)]),
            ("anti", anti_sql, [(unmatched_n, unmatched_sum)]),
        ):
            hinted = fx.make_manual_hint(
                sql, rules, dim="time", n=4, output="keep", fetch="concurrent")
            with fx.auto_parallel(False):
                fx.assert_query_matches(f"{name} serial", sql, expected)
                fx.assert_query_matches(f"{name} hint", hinted, expected)
            with fx.auto_parallel(True):
                fx.assert_query_matches(f"{name} auto", sql, expected)

        # Count-only SEMI/ANTI take the join-dropping shortcut. The ordinary key k is
        # nullable, so NULL-key rows do not match themselves and must not be folded into
        # the matched/all-probe counts. Use the bare table so the probe really is a scan
        # when the shortcut inspects it.
        raw_table = f"{fx.FEATURE_DB}.t"
        nullable_n = sum(1 for row in fx.T_ROWS if row[2] is None)
        matched_count_n = len(fx.T_ROWS) - nullable_n
        for name, join_kw, expected in (
            ("semi-count", "LEFT SEMI JOIN", [(matched_count_n,)]),
            ("anti-count", "LEFT ANTI JOIN", [(nullable_n,)]),
        ):
            sql = (f"SELECT COUNT(*) FROM {raw_table} a {join_kw} {raw_table} b "
                   "ON a.ts = b.ts AND a.k = b.k")
            hinted = fx.make_manual_hint(
                sql, rules, dim="time", n=4, output="keep", fetch="concurrent")
            with fx.auto_parallel(False):
                fx.assert_query_matches(f"{name} serial", sql, expected)
                fx.assert_query_matches(f"{name} hint", hinted, expected)
            with fx.auto_parallel(True):
                fx.assert_query_matches(f"{name} auto", sql, expected)

    def test_asof_time_partition_carry_and_strict_dir(self):
        """Strict and inclusive ASOF self joins across shard boundaries.

        Check that strict and inclusive ASOF self joins carry the expected values across time shard boundaries in serial, manual-hint and auto-parallel execution.

        Since: v3.5.0.0
        """
        start, end = 200, 600
        n = end - start
        ids = list(range(start, end))
        range_sql = (f"a.ts >= {fx.BASE_TS + start * 1000} AND "
                     f"a.ts < {fx.BASE_TS + end * 1000} AND "
                     f"b.ts >= {fx.BASE_TS + start * 1000} AND "
                     f"b.ts < {fx.BASE_TS + end * 1000}")

        # Strict `>`: the first probe row has no earlier right row; every other probe matches
        # the previous right row (which may live in the previous time shard: carry row).
        strict_sql = (
            "SELECT COUNT(*), COUNT(a.id), COUNT(b.id), SUM(a.id), SUM(b.id) "
            f"FROM t a LEFT ASOF JOIN t b ON a.ts > b.ts WHERE {range_sql}")
        # The WHERE on b.ts null-rejects the unmatched first probe row; the remaining rows
        # match the previous right row (including a row carried across a shard boundary).
        strict_expected = [(n - 1, n - 1, n - 1, sum(ids[1:]), sum(ids[:-1]))]
        rules = "aggregate(all, 4, time, range), join(all, 4, time, range)"
        hinted_strict = fx.make_manual_hint(
            strict_sql, rules, dim="time", n=4,
            output="keep", fetch="concurrent")
        with fx.auto_parallel(False):
            fx.assert_query_matches("asof strict serial", strict_sql, strict_expected)
            fx.assert_query_matches("asof strict hint", hinted_strict, strict_expected)
            fx.assert_plan_parallel("asof strict hint plan", hinted_strict)
        with fx.auto_parallel(True):
            fx.assert_query_matches("asof strict auto", strict_sql, strict_expected)

        # Inclusive `>=`: every probe matches its own row.
        incl_sql = (
            "SELECT COUNT(*), COUNT(a.id), COUNT(b.id), SUM(a.id), SUM(b.id) "
            f"FROM t a LEFT ASOF JOIN t b ON a.ts >= b.ts WHERE {range_sql}")
        incl_expected = [(n, n, n, sum(ids), sum(ids))]
        hinted_incl = fx.make_manual_hint(
            incl_sql, rules, dim="time", n=4,
            output="keep", fetch="concurrent")
        with fx.auto_parallel(False):
            fx.assert_query_matches("asof incl serial", incl_sql, incl_expected)
            fx.assert_query_matches("asof incl hint", hinted_incl, incl_expected)
            fx.assert_plan_parallel("asof incl hint plan", hinted_incl)
        with fx.auto_parallel(True):
            fx.assert_query_matches("asof incl auto", incl_sql, incl_expected)

    def _window_oracle(self, start, end, offset_sec):
        n = end - start
        rows = []
        for i in range(n):
            lo = max(0, i - offset_sec)
            hi = min(n - 1, i + offset_sec)
            candidates = list(range(start + lo, start + hi + 1))
            rows.append((len(candidates), len(candidates), sum(candidates)))
        return rows

    def test_window_join_offset_expansion(self):
        """LEFT WINDOW join expands each build slice by its offsets.

        Check that each build slice is expanded by the configured left and right offsets and that the joined results match the oracle in serial and parallel modes.

        Since: v3.5.0.0
        """
        for offset_sec in (0, 1, 2):
            start, end = 100, 300
            rows = fx.rows_in_range(start, end)
            range_sql = (
                f"a.ts >= {fx.BASE_TS + start * 1000} AND "
                f"a.ts < {fx.BASE_TS + end * 1000} AND "
                f"b.ts >= {fx.BASE_TS + start * 1000} AND "
                f"b.ts < {fx.BASE_TS + end * 1000}")
            sql = (
                "SELECT COUNT(*), COUNT(b.id), SUM(b.id) FROM t a "
                "LEFT WINDOW JOIN t b "
                f"WINDOW_OFFSET(-{offset_sec}s, {offset_sec}s) "
                f"WHERE {range_sql}")
            expected = self._window_oracle(start, end, offset_sec)
            hinted = fx.make_manual_hint(
                sql, "aggregate(all, 4, time, range), join(all, 4, time, range)",
                dim="time", n=4, output="keep", fetch="concurrent")
            with fx.auto_parallel(False):
                fx.assert_query_matches(
                    f"window offset {offset_sec} serial", sql, expected,
                    ordered=False)
                fx.assert_query_matches(
                    f"window offset {offset_sec} hint", hinted, expected,
                    ordered=False)
                fx.assert_plan_parallel(
                    f"window offset {offset_sec} hint plan", hinted)
            with fx.auto_parallel(True):
                fx.assert_query_matches(
                    f"window offset {offset_sec} auto", sql, expected,
                    ordered=False)

    def test_filtered_left_asof_count_proofs(self):
        """Filtered LEFT ASOF COUNT(*) rewrites preserve exact row counts.

        Check that filtered LEFT ASOF COUNT(*) rewrites preserve exact row counts and predicate semantics under serial and parallel execution.

        Since: v3.5.0.0
        """
        count_sql = "SELECT COUNT(*) FROM t a LEFT ASOF JOIN t b ON a.ts >= b.ts "
        start = fx.BASE_TS

        # Unfiltered: COUNT(*) is the left row count.
        sql = count_sql + f"WHERE a.ts >= {start + 100 * 1000} AND a.ts < {start + 500 * 1000}"
        hinted = fx.make_manual_hint(
            sql, "aggregate(all, 4, duration, range)", dim="duration", n=4)
        with fx.auto_parallel(False):
            fx.assert_query_matches("left asof plain serial", sql, [(400,)])
            fx.assert_query_matches("left asof plain hint", hinted, [(400,)])
        with fx.auto_parallel(True):
            fx.assert_query_matches("left asof plain auto", sql, [(400,)])

        # Upper-bound filters that all self-matches satisfy.
        for upper in (400, 500):
            sql = (count_sql +
                   f"WHERE a.ts < {start + 400 * 1000} AND b.ts < {start + upper * 1000}")
            with fx.auto_parallel(False):
                fx.assert_query_matches(f"left asof upper {upper}", sql, [(400,)])
            with fx.auto_parallel(True):
                fx.assert_query_matches(
                    f"left asof upper {upper} auto", sql, [(400,)])
        sql = count_sql + (
            f"WHERE a.ts < {start + 400 * 1000} AND b.ts <= {start + 400 * 1000}")
        with fx.auto_parallel(False):
            fx.assert_query_matches("left asof upper le", sql, [(400,)])

        # Negative shapes keep the join and must still return the exact filtered count.
        rows_0_600 = fx.rows_in_range(0, 600)
        k_zero = sum(1 for row in rows_0_600 if row[2] == 0)
        sql = count_sql + (
            f"WHERE a.ts < {start + 600 * 1000} AND b.k = 0")
        with fx.auto_parallel(False):
            fx.assert_query_matches("left asof col filter", sql, [(k_zero,)])
        or_expected = sum(
            1 for row in rows_0_600
            if row[0] < start + 400 * 1000 or row[2] == 0)
        sql = count_sql + (
            f"WHERE a.ts < {start + 600 * 1000} AND "
            f"(b.ts < {start + 400 * 1000} OR b.k = 0)")
        with fx.auto_parallel(False):
            fx.assert_query_matches("left asof or filter", sql, [(or_expected,)])
        lower_col_expected = sum(
            1 for row in rows_0_600
            if row[0] > start + 100 * 1000 and row[2] == 0)
        sql = count_sql + (
            f"WHERE a.ts < {start + 600 * 1000} AND b.ts > {start + 100 * 1000} "
            "AND b.k = 0")
        with fx.auto_parallel(False):
            fx.assert_query_matches("left asof lower+col filter", sql,
                                    [(lower_col_expected,)])

        # A derived build input truncated by a non-timestamp ORDER BY ... LIMIT/OFFSET keeps
        # only one row even though its underlying scan range matches the probe.
        raw_table = f"{fx.FEATURE_DB}.t"
        bound = start + 1000 * 1000
        for offset in (0, 1):
            right = (f"(SELECT ts, k, id FROM {raw_table} WHERE ts < {bound} "
                     f"ORDER BY id DESC LIMIT 1 OFFSET {offset})")
            sql = (f"SELECT COUNT(*) FROM {raw_table} a LEFT ASOF JOIN {right} b "
                   f"ON a.ts >= b.ts WHERE a.ts < {bound} AND b.ts < {bound}")
            for auto in (False, True):
                with fx.auto_parallel(auto):
                    fx.assert_query_matches(
                        f"left asof build limit offset={offset} auto={auto}",
                        sql, [(offset + 1,)])

        # LEFT WINDOW COUNT stays a per-left-row window aggregate and must not be dropped.
        w_start, w_end = 100, 160
        range_sql = (
            f"a.ts >= {start + w_start * 1000} AND a.ts < {start + w_end * 1000} AND "
            f"b.ts >= {start + w_start * 1000} AND b.ts < {start + w_end * 1000}")
        window_sql = (
            "SELECT COUNT(*), COUNT(b.id), SUM(b.id) FROM t a "
            "LEFT WINDOW JOIN t b WINDOW_OFFSET(-1s, 1s) "
            f"WHERE {range_sql}")
        expected = self._window_oracle(w_start, w_end, 1)
        with fx.auto_parallel(False):
            fx.assert_query_matches("window count serial", window_sql, expected,
                                    ordered=False)
        with fx.auto_parallel(True):
            fx.assert_query_matches("window count auto", window_sql, expected,
                                    ordered=False)

    def test_self_match_rewrites_and_negatives(self):
        """Self-match rewrites keep exact LEFT/FULL/SEMI/ANTI semantics.

        Check that self-match rewrites keep exact LEFT, FULL, SEMI and ANTI join semantics and handle negative filter cases correctly.

        Since: v3.5.0.0
        """
        start, end = 0, 400
        rows = fx.rows_in_range(start, end)
        n = len(rows)
        ids = [row[1] for row in rows]
        sum_ids = sum(ids)
        range_sql = (f"a.ts >= {fx.BASE_TS + start * 1000} AND "
                     f"a.ts < {fx.BASE_TS + end * 1000} AND "
                     f"b.ts >= {fx.BASE_TS + start * 1000} AND "
                     f"b.ts < {fx.BASE_TS + end * 1000}")

        base = (
            f"SELECT ts, id, k FROM t WHERE ts >= {fx.BASE_TS + start * 1000} "
            f"AND ts < {fx.BASE_TS + end * 1000}")
        positive_sql = (
            "SELECT COUNT(*), COUNT(a.id), COUNT(b.id), SUM(a.id), SUM(b.id) "
            f"FROM ({base}) a FULL JOIN ({base}) b ON a.ts = b.ts")
        left_sql = (
            "SELECT COUNT(*), COUNT(a.id), COUNT(b.id), SUM(a.id), SUM(b.id) "
            f"FROM ({base}) a LEFT JOIN ({base}) b ON a.ts = b.ts")
        expected_positive = [(n, n, n, sum_ids, sum_ids)]
        with fx.auto_parallel(False):
            fx.assert_query_matches("full self-match serial", positive_sql,
                                    expected_positive)
            fx.assert_query_matches("left self-match serial", left_sql,
                                    expected_positive)
        with fx.auto_parallel(True):
            fx.assert_query_matches("full self-match auto", positive_sql,
                                    expected_positive)
            fx.assert_query_matches("left self-match auto", left_sql,
                                    expected_positive)

        # Negative FULL: no pair matches; every left and right row is preserved separately.
        # Use derived tables so the range restriction does not null-reject outer rows.
        derived_range = base
        neg_full_sql = (
            "SELECT COUNT(*), COUNT(a.id), COUNT(b.id), SUM(a.id), SUM(b.id) "
            f"FROM ({derived_range}) a FULL JOIN ({derived_range}) b "
            "ON a.ts = b.ts AND a.k > b.k")
        with fx.auto_parallel(False):
            fx.assert_query_matches(
                "full self-match negative", neg_full_sql,
                [(2 * n, n, n, sum_ids, sum_ids)])
        with fx.auto_parallel(True):
            fx.assert_query_matches(
                "full self-match negative auto", neg_full_sql,
                [(2 * n, n, n, sum_ids, sum_ids)])

        # Negative LEFT: all left rows are null-extended on the right.
        neg_left_sql = (
            "SELECT COUNT(*), COUNT(a.id), COUNT(b.id), SUM(a.id), SUM(b.id) "
            f"FROM ({derived_range}) a LEFT JOIN ({derived_range}) b "
            "ON a.ts = b.ts AND a.k > b.k")
        with fx.auto_parallel(False):
            fx.assert_query_matches(
                "left self-match negative", neg_left_sql,
                [(n, n, 0, sum_ids, None)])
        with fx.auto_parallel(True):
            fx.assert_query_matches(
                "left self-match negative auto", neg_left_sql,
                [(n, n, 0, sum_ids, None)])

        # SEMI/ANTI count-only self-match shapes.
        semi_sql = (
            "SELECT COUNT(*), SUM(a.id) FROM "
            f"({base}) a LEFT SEMI JOIN ({base}) b ON a.ts = b.ts")
        anti_sql = (
            "SELECT COUNT(*), SUM(a.id) FROM "
            f"({base}) a LEFT ANTI JOIN ({base}) b ON a.ts = b.ts")
        for auto in (False, True):
            with fx.auto_parallel(auto):
                fx.assert_query_matches(f"self semi auto={auto}", semi_sql,
                                        [(n, sum_ids)])
                fx.assert_query_matches(f"self anti auto={auto}", anti_sql,
                                        [(0, None)])

        neg_semi = (
            "SELECT COUNT(*), SUM(a.id) FROM "
            f"({base}) a LEFT SEMI JOIN ({base}) b ON a.ts = b.ts AND a.k > b.k")
        neg_anti = (
            "SELECT COUNT(*), SUM(a.id) FROM "
            f"({base}) a LEFT ANTI JOIN ({base}) b ON a.ts = b.ts AND a.k > b.k")
        with fx.auto_parallel(False):
            fx.assert_query_matches("self semi negative", neg_semi, [(0, None)])
            fx.assert_query_matches("self anti negative", neg_anti, [(n, sum_ids)])

        # Narrower right range: only rows inside the intersection match.
        right_end = 250
        right_base = (
            f"SELECT ts, id FROM t WHERE ts >= {fx.BASE_TS} "
            f"AND ts < {fx.BASE_TS + right_end * 1000}")
        semi_narrow = (
            "SELECT COUNT(*), SUM(a.id) FROM "
            f"({base}) a LEFT SEMI JOIN ({right_base}) b ON a.ts = b.ts")
        anti_narrow = (
            "SELECT COUNT(*), SUM(a.id) FROM "
            f"({base}) a LEFT ANTI JOIN ({right_base}) b ON a.ts = b.ts")
        overlap_ids = list(range(0, right_end))
        with fx.auto_parallel(False):
            fx.assert_query_matches(
                "self semi narrow", semi_narrow,
                [(len(overlap_ids), sum(overlap_ids))])
            fx.assert_query_matches(
                "self anti narrow", anti_narrow,
                [(n - len(overlap_ids), sum(ids) - sum(overlap_ids))])

        # A limited build stream is not the full table; self-match rewrites must keep the join.
        raw_table = f"{fx.FEATURE_DB}.t"
        limited_right = f"(SELECT ts FROM {raw_table} LIMIT 1 OFFSET 1)"
        limited_cases = (
            ("limited semi", "LEFT SEMI JOIN", 1),
            ("limited anti", "LEFT ANTI JOIN", len(fx.T_ROWS) - 1),
            ("limited left", "LEFT JOIN", len(fx.T_ROWS)),
            ("limited full", "FULL JOIN", len(fx.T_ROWS)),
        )
        for name, join_kw, expected_count in limited_cases:
            sql = (f"SELECT COUNT(*) FROM {raw_table} a {join_kw} {limited_right} b "
                   "ON a.ts = b.ts")
            for auto in (False, True):
                with fx.auto_parallel(auto):
                    fx.assert_query_matches(f"{name} auto={auto}", sql, [(expected_count,)])

        # Derived-table ordinary columns keep colId=0 after flattening; different underlying
        # columns on the two sides must not be mistaken for the same self-match key.
        derived_diff_left = f"(SELECT ts, k, id FROM {raw_table})"
        for name, join_kw, expected_count in (
            ("derived different columns semi", "LEFT SEMI JOIN", 0),
            ("derived different columns anti", "LEFT ANTI JOIN", len(fx.T_ROWS)),
        ):
            sql = (f"SELECT COUNT(*) FROM {derived_diff_left} a {join_kw} "
                   f"{derived_diff_left} b ON a.ts = b.ts AND a.k = b.id")
            for auto in (False, True):
                with fx.auto_parallel(auto):
                    fx.assert_query_matches(f"{name} auto={auto}", sql, [(expected_count,)])

    def test_full_theta_expansion_and_multi_agg(self):
        """FULL theta count expansion equals the exact FULL join cardinality.

        Check that FULL theta join count expansion equals the exact FULL join cardinality for single and multiple aggregate projections.

        Since: v3.5.0.0
        """
        start, end = 0, 60
        rows = fx.rows_in_range(start, end)
        matched_pairs = 0
        matched_left = set()
        matched_right = set()
        for li, left in enumerate(rows):
            for ri, right in enumerate(rows):
                if left[2] is None or right[2] is None:
                    continue
                if left[2] > right[2]:
                    matched_pairs += 1
                    matched_left.add(li)
                    matched_right.add(ri)
        unmatched_left = len(rows) - len(matched_left)
        unmatched_right = len(rows) - len(matched_right)
        total = matched_pairs + unmatched_left + unmatched_right
        range_sql = (
            f"a.ts >= {fx.BASE_TS + start * 1000} AND "
            f"a.ts < {fx.BASE_TS + end * 1000} AND "
            f"b.ts >= {fx.BASE_TS + start * 1000} AND "
            f"b.ts < {fx.BASE_TS + end * 1000}")
        derived_range = (
            f"SELECT ts, id, k FROM t WHERE ts >= {fx.BASE_TS + start * 1000} "
            f"AND ts < {fx.BASE_TS + end * 1000}")
        count_sql = (
            "SELECT COUNT(*) FROM "
            f"({derived_range}) a FULL JOIN ({derived_range}) b ON a.k > b.k")
        hinted = fx.make_manual_hint(
            count_sql, "join(all, 4, table, range)", dim="table", n=4,
            output="none", fetch="concurrent")
        with fx.auto_parallel(False):
            fx.assert_query_matches("full theta serial", count_sql, [(total,)])
            fx.assert_query_matches("full theta hint", hinted, [(total,)])
            hint_plan = fx.explain_static(hinted)
            assert hint_plan.count("algo=Theta(BlockNestedLoop)") >= 2, (
                "manual FULL theta rule did not expand the FULL join:\n" + hint_plan)
            assert "Left Anti Join" in hint_plan, (
                "FULL theta expansion must include the ANTI branch:\n" + hint_plan)
        with fx.auto_parallel(True):
            fx.assert_query_matches("full theta auto", count_sql, [(total,)])

        # Multiple aggregates prevent the count-only rewrite but must keep the same pairs.
        sum_a = 0
        sum_b = 0
        out_rows = 0
        for li, left in enumerate(rows):
            for ri, right in enumerate(rows):
                if left[2] is not None and right[2] is not None and left[2] > right[2]:
                    out_rows += 1
                    sum_a += left[1]
                    sum_b += right[1]
        left_matched_ids = {rows[li][1] for li in matched_left}
        right_matched_ids = {rows[ri][1] for ri in matched_right}
        for left in rows:
            if left[1] not in left_matched_ids:
                out_rows += 1
                sum_a += left[1]
        for right in rows:
            if right[1] not in right_matched_ids:
                out_rows += 1
                sum_b += right[1]
        multi_sql = (
            "SELECT COUNT(*), SUM(a.id), SUM(b.id) FROM "
            f"({derived_range}) a FULL JOIN ({derived_range}) b ON a.k > b.k")
        with fx.auto_parallel(False):
            fx.assert_query_matches(
                "full theta multi-agg serial", multi_sql,
                [(out_rows, sum_a, sum_b)])
        with fx.auto_parallel(True):
            fx.assert_query_matches(
                "full theta multi-agg auto", multi_sql,
                [(out_rows, sum_a, sum_b)])

    def test_cross_theta_identity_projection(self):
        """Row-output CROSS theta join maintains exact Cartesian output.

        Check that a row-output CROSS theta join keeps the exact Cartesian output and projection values in serial and parallel modes.

        Since: v3.5.0.0
        """
        start, end = 0, 20
        ids = list(range(start, end))
        range_sql = (
            f"a.ts >= {fx.BASE_TS + start * 1000} AND "
            f"a.ts < {fx.BASE_TS + end * 1000} AND "
            f"b.ts >= {fx.BASE_TS + start * 1000} AND "
            f"b.ts < {fx.BASE_TS + end * 1000}")
        expected = [(a, b) for a in ids for b in ids]

        sql = (
            "SELECT a.id, b.id FROM t a CROSS JOIN t b "
            f"WHERE {range_sql}")
        hinted = fx.make_manual_hint(
            sql, "join(all, 4, table, range)", dim="table", n=4,
            output="keep", fetch="concurrent")
        with fx.auto_parallel(False):
            fx.assert_query_matches("cross serial", sql, expected, ordered=False)
            fx.assert_query_matches("cross hint", hinted, expected, ordered=False)
            fx.assert_plan_parallel("cross hint plan", hinted)
        with fx.auto_parallel(True):
            fx.assert_query_matches("cross auto", sql, expected, ordered=False)

        alias_sql = (
            "SELECT a.id AS x, b.id AS y FROM t a CROSS JOIN t b "
            f"WHERE {range_sql}")
        alias_hint = fx.make_manual_hint(
            alias_sql, "join(all, 4, table, range)", dim="table", n=4,
            output="keep", fetch="concurrent")
        with fx.auto_parallel(False):
            fx.assert_query_matches("cross alias hint", alias_hint, expected,
                                    ordered=False)

        expr_sql = (
            "SELECT a.id + 1, b.id FROM t a CROSS JOIN t b "
            f"WHERE {range_sql}")
        expr_hint = fx.make_manual_hint(
            expr_sql, "join(all, 4, table, range)", dim="table", n=4,
            output="keep", fetch="concurrent")
        expr_expected = [(a + 1, b) for a in ids for b in ids]
        with fx.auto_parallel(False):
            fx.assert_query_matches("cross expr hint", expr_hint, expr_expected,
                                    ordered=False)

    def test_stable_join_tag_buckets_derived_and_asof(self):
        """Stable-join tag buckets, derived inputs and per-pair ASOF count.

        Check stable-join tag bucket splitting, derived input tables and per-pair ASOF counts against the oracle under serial and parallel execution.

        Since: v3.5.0.0
        """
        # Expected tag-equality join count across all children.
        from collections import Counter
        left_counts = Counter((r[0], r[4]) for r in fx.ST_ROWS_DATA)
        expected_all = sum(c * c for c in left_counts.values())
        expected_gid0 = sum(
            c * c for (ts, gid), c in left_counts.items() if gid == 0)

        join_sql = (
            "SELECT COUNT(*) FROM st a JOIN st b "
            "ON a.ts = b.ts AND a.gid = b.gid")
        join_hint = fx.make_manual_hint(
            join_sql, "aggregate(all, 4, group, range)", dim="group", n=4)
        with fx.auto_parallel(False):
            fx.assert_query_matches("stable join serial", join_sql,
                                    [(expected_all,)])
            fx.assert_query_matches("stable join hint", join_hint,
                                    [(expected_all,)])
        with fx.auto_parallel(True):
            fx.assert_query_matches("stable join auto", join_sql,
                                    [(expected_all,)])

        filter_sql = (
            "SELECT COUNT(*) FROM st a JOIN st b "
            "ON a.ts = b.ts AND a.gid = b.gid WHERE a.gid = 0")
        with fx.auto_parallel(False):
            fx.assert_query_matches("stable join tag filter", filter_sql,
                                    [(expected_gid0,)])
        with fx.auto_parallel(True):
            fx.assert_query_matches("stable join tag filter auto", filter_sql,
                                    [(expected_gid0,)])

        derived_sql = (
            "SELECT COUNT(*) FROM (SELECT ts, gid, id FROM st) a "
            "JOIN (SELECT ts, gid, id FROM st) b "
            "ON a.ts = b.ts AND a.gid = b.gid")
        with fx.auto_parallel(False):
            fx.assert_query_matches("stable join derived", derived_sql,
                                    [(expected_all,)])
        with fx.auto_parallel(True):
            fx.assert_query_matches("stable join derived auto", derived_sql,
                                    [(expected_all,)])

        # Null-rejecting right filter rewrites LEFT ASOF into the stable-join inner
        # pair ASOF; each left row matches one row per right table in its tag group.
        cutoff_idx = 20
        cutoff = fx.BASE_TS + cutoff_idx * 1000
        expected_filtered = 0
        by_gid_children = {
            gid: [j for j, g in enumerate(fx.ST_GID) if g == gid]
            for gid in set(fx.ST_GID)
        }
        for left in fx.ST_ROWS_DATA:
            if left[0] < cutoff:
                expected_filtered += len(by_gid_children[left[4]])
        asof_sql = (
            "SELECT COUNT(*) FROM st a LEFT ASOF JOIN st b "
            "ON a.ts >= b.ts AND a.gid = b.gid "
            f"WHERE b.ts < {cutoff}")
        asof_hint = fx.make_manual_hint(
            asof_sql, "aggregate(all, 4, group, range)", dim="group", n=4)
        with fx.auto_parallel(False):
            fx.assert_query_matches("stable asof filtered serial", asof_sql,
                                    [(expected_filtered,)])
            fx.assert_query_matches("stable asof filtered hint", asof_hint,
                                    [(expected_filtered,)])

        # Unfiltered LEFT ASOF preserves every left row exactly once.
        left_asof_sql = (
            "SELECT COUNT(*) FROM st a LEFT ASOF JOIN st b "
            "ON a.ts >= b.ts AND a.gid = b.gid")
        with fx.auto_parallel(False):
            fx.assert_query_matches("stable left asof unfiltered", left_asof_sql,
                                    [(len(fx.ST_ROWS_DATA),)])
        with fx.auto_parallel(True):
            fx.assert_query_matches("stable left asof unfiltered auto",
                                    left_asof_sql, [(len(fx.ST_ROWS_DATA),)])

    def test_dense_aggregate_null_cast_and_options(self):
        """Value-range dense aggregation keeps exact groups, NULLs and CAST sums.

        Check that value-range dense aggregation keeps exact groups, NULL handling and CAST aggregate sums in serial and parallel modes.

        Since: v3.5.0.0
        """
        from collections import defaultdict
        groups = defaultdict(lambda: [0, 0, False])
        for ts, rid, g, d in fx.DENSE_ROWS:
            entry = groups[g]
            entry[0] += 1
            if d is not None:
                entry[1] += int(d * 1000)
                entry[2] = True
        expected = [
            (g, count, total if has else None)
            for g, (count, total, has) in groups.items()
        ]
        range_sql = (
            f"ts >= {fx.BASE_TS} AND ts < {fx.BASE_TS + len(fx.DENSE_ROWS) * 1000}")
        sql = (
            "SELECT g, COUNT(*), SUM(CAST(d * 1000 AS BIGINT)) FROM td "
            f"WHERE {range_sql} GROUP BY g")

        with fx.auto_parallel(False):
            fx.assert_query_matches("dense serial", sql, expected, ordered=False)
        with fx.auto_parallel(True):
            fx.assert_query_matches("dense auto", sql, expected, ordered=False)

        variants = [
            ("table", "aggregate(all, 8, table, range, key_range)"),
            ("duration", "aggregate(all, 8, duration, range, key_range)"),
            ("time", "aggregate(all, 8, time, range, key_range)"),
            ("table_opt_lo_hi",
             "aggregate(all, 8, table, range, key_range, 'lo=0;hi=999')"),
            ("table_opt_bounds",
             "aggregate(all, 8, table, range, key_range, 'bounds=-1,11')"),
        ]
        for label, rule in variants:
            dim = label.split("_")[0]
            hinted = fx.make_manual_hint(
                sql, rule, dim=dim, n=8, output="keep", fetch="concurrent")
            with fx.auto_parallel(False):
                fx.assert_query_matches(f"dense {label}", hinted, expected,
                                        ordered=False)
                fx.assert_plan_parallel(f"dense {label} plan", hinted)

    def test_multilevel_subqueries_and_repeat_fetch(self):
        """Nested aggregates, outer INTERVAL and repeated parallel fetches match.

        Check nested aggregate subqueries, an outer INTERVAL and repeated parallel fetches against the serial baseline and oracle results.

        Since: v3.5.0.0
        """
        start, end = 0, 40
        rows = fx.rows_in_range(start, end)
        range_sql = (
            f"a.ts >= {fx.BASE_TS + start * 1000} AND "
            f"a.ts < {fx.BASE_TS + end * 1000} AND "
            f"b.ts >= {fx.BASE_TS + start * 1000} AND "
            f"b.ts < {fx.BASE_TS + end * 1000}")

        # Nested group by over a parallel inner join.
        groups = {}
        for ts, rid, k, v in rows:
            g = rid % 7
            s = None if v is None else v + v
            if g not in groups:
                groups[g] = [0, 0, False]
            groups[g][0] += 1
            if s is not None:
                groups[g][1] += s
                groups[g][2] = True
        nested_expected = [
            (g, cnt, total if has else None)
            for g, (cnt, total, has) in groups.items()
        ]
        nested_sql = (
            "SELECT g, COUNT(*), SUM(s) FROM ("
            "SELECT a.id % 7 AS g, a.v + b.v AS s FROM t a JOIN t b "
            f"ON a.ts = b.ts WHERE {range_sql}) sub GROUP BY g")
        nested_hint = fx.make_manual_hint(
            nested_sql, "aggregate(all, 4, time, range), join(all, 4, time, range)",
            dim="time", n=4, output="keep", fetch="concurrent")
        with fx.auto_parallel(False):
            fx.assert_query_matches("nested serial", nested_sql, nested_expected,
                                    ordered=False)
            fx.assert_query_matches("nested hint", nested_hint, nested_expected,
                                    ordered=False)
        with fx.auto_parallel(True):
            fx.assert_query_matches("nested auto", nested_sql, nested_expected,
                                    ordered=False)

        # Outer INTERVAL over a parallel join subquery.
        interval_groups = {}
        window_ms = 10_000
        for ts, rid, k, v in rows:
            w = ts - (ts % window_ms)
            s = None if v is None else v + v
            if w not in interval_groups:
                interval_groups[w] = [0, 0, False]
            interval_groups[w][0] += 1
            if s is not None:
                interval_groups[w][1] += s
                interval_groups[w][2] = True
        interval_expected = [
            (w, cnt, total if has else None)
            for w, (cnt, total, has) in interval_groups.items()
        ]
        interval_sql = (
            "SELECT CAST(_wstart AS BIGINT), COUNT(*), SUM(s) FROM ("
            "SELECT a.ts, a.v + b.v AS s FROM t a JOIN t b "
            f"ON a.ts = b.ts WHERE {range_sql}) sub INTERVAL(10s)")
        interval_hint = fx.make_manual_hint(
            interval_sql, "interval(all, 4, time, range), join(all, 4, time, range)",
            dim="time", n=4, output="keep", fetch="concurrent")
        with fx.auto_parallel(False):
            fx.assert_query_matches("interval nested serial", interval_sql,
                                    interval_expected)
            fx.assert_query_matches("interval nested hint", interval_hint,
                                    interval_expected)
        with fx.auto_parallel(True):
            fx.assert_query_matches("interval nested auto", interval_sql,
                                    interval_expected)

        # Scalar projection over a parallel inner join.
        proj_expected = [
            (rid, None if v is None else v * 2 + 1, rid)
            for ts, rid, k, v in rows
        ]
        proj_sql = (
            "SELECT a.id, a.v * 2 + 1, b.id FROM t a JOIN t b "
            f"ON a.ts = b.ts WHERE {range_sql}")
        proj_hint = fx.make_manual_hint(
            proj_sql, "join(all, 4, time, range)", dim="time", n=4,
            output="keep", fetch="concurrent")
        with fx.auto_parallel(False):
            fx.assert_query_matches("projection serial", proj_sql, proj_expected,
                                    ordered=False)
            fx.assert_query_matches("projection hint", proj_hint, proj_expected,
                                    ordered=False)

        # Repeat the parallel row query to catch fetch/tail block races.
        repeat_sql = proj_hint
        for round_idx in range(12):
            fx.assert_query_matches(f"repeat fetch {round_idx}", repeat_sql,
                                    proj_expected, ordered=False)

    @staticmethod
    def _distinct_k_oracle():
        ks = {row[2] for row in fx.T_ROWS if row[2] is not None}
        return (len(ks), sum(ks), float(sum(ks)) / len(ks), min(ks), max(ks))

    def test_sort_limit_and_global_distinct_parallel(self):
        """Finite SORT+LIMIT and global DISTINCT aggregates distribute exactly.

        Check that a finite top-N sort merges per-shard top-N rows with the
        global LIMIT/OFFSET, and that a global DISTINCT aggregate distributes
        through the distinct-key grouped inner aggregate, matching the serial
        result and showing real parallel shards.

        Since: v3.5.0.0
        """
        start, end = 0, fx.T_ROW_COUNT
        rng = fx.time_range(start, end)

        limit_sql = (
            "SELECT id, k, v FROM t "
            f"WHERE {rng} ORDER BY id DESC LIMIT 23 OFFSET 11"
        )
        with fx.auto_parallel(False):
            expected = fx.fetch(limit_sql)
            hinted = fx.make_manual_hint(
                limit_sql, "sort(all, 4, time, range)", dim="time", n=4,
                output="keep", fetch="concurrent")
            fx.assert_same_rows("sort-limit time rows", fx.fetch(hinted), expected, True)
            plan = fx.pq.explain_verbose(hinted)
            parallel, reason = fx.pq.parallel_evidence(plan)
            assert parallel, f"sort-limit time not parallel: {reason}"
            assert "time" in fx.pq.executor_inputs(plan), (
                f"sort-limit time shards missing: {fx.pq.executor_inputs(plan)}")

            super_limit = (
                "SELECT id, k, v FROM st "
                "ORDER BY id DESC LIMIT 23 OFFSET 11"
            )
            super_expected = fx.fetch(super_limit)
            super_hinted = fx.make_manual_hint(
                super_limit, "sort(all, 4, table, range)", dim="table", n=4,
                output="keep", fetch="concurrent")
            fx.assert_same_rows("sort-limit table rows", fx.fetch(super_hinted),
                                super_expected, True)
            plan = fx.pq.explain_verbose(super_hinted)
            parallel, reason = fx.pq.parallel_evidence(plan)
            assert parallel, f"sort-limit table not parallel: {reason}"
            assert "table" in fx.pq.executor_inputs(plan), (
                f"sort-limit table shards missing: {fx.pq.executor_inputs(plan)}")

            distinct_sql = (
                "SELECT COUNT(DISTINCT k), SUM(DISTINCT k), AVG(DISTINCT k), "
                "MIN(DISTINCT k), MAX(DISTINCT k) "
                f"FROM t WHERE {rng}"
            )
            expected = self._distinct_k_oracle()
            fx.assert_same_rows("distinct serial", fx.fetch(distinct_sql),
                                [expected], True)
            distinct_hint = fx.make_manual_hint(
                distinct_sql, "aggregate(all, 4, time, range)", dim="time", n=4,
                output="keep", fetch="concurrent")
            fx.assert_same_rows("distinct hint", fx.fetch(distinct_hint),
                                [expected], True)
            plan = fx.pq.explain_verbose(distinct_hint)
            parallel, reason = fx.pq.parallel_evidence(plan)
            assert parallel, f"distinct hint not parallel: {reason}"
            assert "time" in fx.pq.executor_inputs(plan), (
                f"distinct hint time shards missing: {fx.pq.executor_inputs(plan)}")

            super_distinct = (
                "SELECT COUNT(DISTINCT k), SUM(DISTINCT k) FROM st"
            )
            super_expected = fx.fetch(super_distinct)
            super_hint = fx.make_manual_hint(
                super_distinct, "aggregate(all, 4, table, range)", dim="table",
                n=4, output="keep", fetch="concurrent")
            fx.assert_same_rows("distinct super hint", fx.fetch(super_hint),
                                super_expected, True)
            plan = fx.pq.explain_verbose(super_hint)
            parallel, reason = fx.pq.parallel_evidence(plan)
            assert parallel, f"distinct super hint not parallel: {reason}"
            assert "table" in fx.pq.executor_inputs(plan), (
                f"distinct super table shards missing: {fx.pq.executor_inputs(plan)}")

    def test_interval_method_aliases_parallel(self):
        """INTERVAL accepts hash/metadata as range aliases and stays parallel.

        Check that an INTERVAL rule carrying hash or metadata produces the
        ordered two-phase interval plan and exact serial-equivalent results.

        Since: v3.5.0.0
        """
        rng = fx.time_range(0, fx.T_ROW_COUNT)
        sql = (
            "SELECT CAST(_wstart AS BIGINT), COUNT(*), SUM(v) FROM t "
            f"WHERE {rng} INTERVAL(1s)"
        )
        with fx.auto_parallel(False):
            expected = fx.fetch(sql)
            assert len(expected) > 100
            for method in ("hash", "metadata"):
                hinted = fx.make_manual_hint(
                    sql, f"interval(all, 4, time, {method})", dim="time",
                    method=method, n=4, output="keep", fetch="concurrent")
                fx.assert_same_rows(f"interval-{method} rows", fx.fetch(hinted),
                                    expected, True)
                plan = fx.pq.explain_verbose(hinted)
                parallel, reason = fx.pq.parallel_evidence(plan)
                assert parallel, f"interval-{method} not parallel: {reason}"
                assert "time" in fx.pq.executor_inputs(plan), (
                    f"interval-{method} time shards missing: "
                    f"{fx.pq.executor_inputs(plan)}")

    def test_block_range_dimensions_parallel(self):
        """BLOCK_RANGE and its storage spellings execute, including auto.

        Check explicit block_range/storage/data_source/datasource hints,
        automatic BLOCK fallback, tag/tbname grouping and dense key-range
        grouping over multiple blocks against exact serial results.

        Since: v3.5.0.0
        """
        db = "pq_blk_feature"
        base = fx.BASE_TS
        hour = 3600 * 1000
        end = base + 2 * hour
        tdSql.execute(f"DROP DATABASE IF EXISTS {db}")
        tdSql.execute(
            f"CREATE DATABASE {db} PRECISION 'ms' VGROUPS 1 DURATION 1h "
            "MINROWS 10 MAXROWS 200")
        tdSql.execute(f"CREATE TABLE {db}.t (ts TIMESTAMP, v INT, k INT)")
        try:
            vals = []
            for h in range(2):
                for i in range(4000):
                    idx = h * 4000 + i
                    ts = base + h * hour + i * 10
                    v = (idx % 8000) - 4000
                    vals.append(f"({ts},{v},{idx})")
            for start in range(0, len(vals), 200):
                tdSql.execute(
                    f"INSERT INTO {db}.t VALUES " + ",".join(vals[start:start + 200]))
            tdSql.execute(f"FLUSH DATABASE {db}")

            rng = f"ts >= {base} AND ts < {end}"
            sql = (
                "SELECT COUNT(*), SUM(CAST(v AS BIGINT)), MIN(v), MAX(v) "
                f"FROM {db}.t WHERE {rng}"
            )
            expected = [(8000, -4000, -4000, 3999)]
            fx.pq.wait_files_visible(sql, "block feature db")
            with fx.auto_parallel(False):
                fx.assert_query_matches("block serial", sql, expected, True)
                for dim in ("block_range", "storage", "data_source", "datasource"):
                    hinted = fx.make_manual_hint(
                        sql, f"aggregate(all, 4, {dim}, range)", dim=dim, n=4,
                        output="keep", fetch="concurrent")
                    fx.assert_query_matches(f"block {dim} rows", hinted, expected, True)
                    plan = fx.pq.explain_verbose(hinted)
                    parallel, reason = fx.pq.parallel_evidence(plan)
                    assert parallel, f"block {dim} not parallel: {reason}"
                    assert "block_range" in fx.pq.executor_inputs(plan), (
                        f"block {dim} shards missing: {fx.pq.executor_inputs(plan)}")

                scan_sql = (
                    "SELECT COUNT(*), SUM(CAST(v AS BIGINT)) "
                    f"FROM {db}.t WHERE {rng}"
                )
                scan_expected = [(8000, -4000)]
                scan_hint = fx.make_manual_hint(
                    scan_sql, "scan(all, 4, block_range, range)", dim="block_range", n=4,
                    output="keep", fetch="concurrent")
                fx.assert_query_matches("block scan rows", scan_hint, scan_expected, True)
                plan = fx.pq.explain_verbose(scan_hint)
                parallel, reason = fx.pq.parallel_evidence(plan)
                assert parallel, f"block scan not parallel: {reason}"
                assert "block_range" in fx.pq.executor_inputs(plan), (
                    f"block scan shards missing: {fx.pq.executor_inputs(plan)}")

                count_sql = f"SELECT COUNT(*) FROM {db}.t WHERE {rng}"
                count_hint = fx.make_manual_hint(
                    count_sql, "aggregate(all, 4, block_range, range)",
                    dim="block_range", n=4, output="keep", fetch="concurrent")
                fx.assert_query_matches("block count rows", count_hint, [(8000,)], True)
                plan = fx.pq.explain_verbose(count_hint)
                parallel, reason = fx.pq.parallel_evidence(plan)
                assert parallel, f"block count not parallel: {reason}"
                assert "block_range" in fx.pq.executor_inputs(plan), (
                    f"block count shards missing: {fx.pq.executor_inputs(plan)}")

                # Tag/tbname grouping through block shards must route partial
                # rows by group id instead of concatenating duplicate groups.
                for cols, ordered_sql in (
                    ("gid", "SELECT gid, COUNT(*), SUM(v) FROM st GROUP BY gid ORDER BY gid"),
                    ("tbname", "SELECT tbname, COUNT(*), SUM(v) FROM st GROUP BY tbname ORDER BY tbname"),
                ):
                    serial = fx.fetch(ordered_sql)
                    grouped_hint = fx.make_manual_hint(
                        ordered_sql, "aggregate(all, 4, block_range, range)",
                        dim="block_range", n=4, output="keep", fetch="concurrent")
                    fx.assert_same_rows(f"block group {cols}", fx.fetch(grouped_hint),
                                        serial, True)
                    plan = fx.pq.explain_verbose(grouped_hint)
                    parallel, reason = fx.pq.parallel_evidence(plan)
                    assert parallel, f"block group {cols} not parallel: {reason}"

                # Dense value-range aggregation over 8000 signed groups matches
                # the serial groups exactly (no dropped shard boundaries).
                dense_sql = (
                    f"SELECT v, COUNT(*), SUM(CAST(k AS BIGINT)) FROM {db}.t "
                    f"WHERE {rng} GROUP BY v"
                )
                serial_dense = fx.fetch(dense_sql)
                expected_dense = [(v, 1, v + 4000) for v in range(-4000, 4000)]
                assert sorted(serial_dense) == expected_dense
                for dense_label, dense_rule, dense_dim in (
                    ("dense key_range rows", "aggregate(all, 16, block_range, range, key_range)",
                     "block_range"),
                    ("dense key_range dimension rows", "aggregate(all, 16, key_range, range)",
                     "key_range"),
                ):
                    dense_hint = fx.make_manual_hint(
                        dense_sql, dense_rule, dim=dense_dim, n=16, output="keep",
                        fetch="concurrent")
                    fx.assert_same_rows(dense_label, fx.fetch(dense_hint),
                                        serial_dense, False)
                    plan = fx.pq.explain_verbose(dense_hint)
                    parallel, reason = fx.pq.parallel_evidence(plan)
                    assert parallel, f"{dense_label} not parallel: {reason}"

            with fx.auto_parallel(True):
                fx.assert_query_matches("block auto rows", sql, expected, True)
                plan = fx.pq.explain_verbose(sql)
                parallel, reason = fx.pq.parallel_evidence(plan)
                assert parallel, f"block auto not parallel: {reason}"
                assert "block_range" in fx.pq.executor_inputs(plan), (
                    f"block auto shards missing: {fx.pq.executor_inputs(plan)}")
        finally:
            tdSql.execute(f"DROP DATABASE IF EXISTS {db}", queryTimes=1)

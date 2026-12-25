from new_test_framework.utils import tdLog, tdSql, etool, tdCom
from taos import bind2
from taos.cinterface import taos_stmt2_bind_param
import pytest

# ──────────────────────────────────────────────────────────────────────────────
# Database names used by this file
# ──────────────────────────────────────────────────────────────────────────────
DB_TCOL = "test_join_tcol"       # for t_col (non-primary timestamp) tests
DB_SORT = "test_join_tt_sort"    # for TIMETRUNCATE sort-compatibility tests
DB_CROSS_MS = "test_join_tt_sort_ms"
DB_CROSS_US = "test_join_tt_sort_us"
DB_EXPR_US = "test_join_window_expr_us"


class TestJoinTsSort:
    """Consolidated test file for timestamp-related JOIN features.

    Covers:
    1. Non-primary timestamp column (t_col) as join condition — current behavior
       (sections A–H, from test_join_time_col.py)
    2. TIMETRUNCATE sort-compatibility optimization — expected behavior after optimization
       (groups 1–9, from test_join_timetruncate_sort.py)
    3. Additional unique scenarios converted from merged_all.in tests
       (section M)
    4. 九对时间精度的比较、普通 JOIN 与 ASOF JOIN 统一边界矩阵
    """

    # Snapshot plans embed firstDayOfWeek; pin it instead of inheriting the
    # runner's locale. The checked plans use Sunday (0).
    updatecfgDict = {"clientCfg": {"timezone": "Asia/Shanghai", "firstDayOfWeek": 0}}


    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def _asof_precision_expected(self, probes, builds, probe_factor, build_factor, operation, limit, grouped=False):
        expected = []
        for probe_index, probe in enumerate(probes):
            if probe is None and operation != "=":
                continue
            candidates = []
            for build_index, build in enumerate(builds):
                if probe is None or build is None:
                    continue
                if grouped and probe_index % 2 != build_index % 2:
                    continue
                comparison = (probe * probe_factor > build * build_factor) - (probe * probe_factor < build * build_factor)
                matches = {"<": comparison < 0, "<=": comparison <= 0,
                           "=": comparison == 0, ">=": comparison >= 0, ">": comparison > 0}
                if matches[operation]:
                    candidates.append(build)
            candidates.sort(reverse=operation in (">", ">="))
            expected.extend((probe_index, match) for match in candidates[:limit] or [None])
        expected.sort(key=lambda row: (row[0], row[1] is not None, row[1] or 0))
        return expected

    def do_asof_precision_boundary_matrix(self):
        maximum = (1 << 63) - 1
        minimum = -(1 << 63)
        values = {minimum, maximum, -1000001, -1000000, -1000, -1, 0, 1, 1000, 1000000, 1000001}
        for factor in (1000, 1000000):
            boundary = maximum // factor
            for distance in (-1, 0, 1):
                values.add(boundary + distance)
                values.add(-boundary + distance)
        values = sorted(values) + [0, minimum, maximum, None]
        precisions = {"ms": 1000000, "us": 1000, "ns": 1}
        for precision in precisions:
            database = f"asof_boundary_{precision}"
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database} precision '{precision}' vgroups 1 buffer 3")
            tdSql.execute(f"create table {database}.t (ts timestamp, t timestamp, rid int, grp int)")
            rows = " ".join(
                f"('2026-01-01 00:00:00.{index:03d}', "
                f"{'NULL' if value is None else chr(39) + str(value) + chr(39)}, {index}, {index % 2})"
                for index, value in enumerate(values)
            )
            tdSql.execute(f"insert into {database}.t values {rows}")

        for left_precision, left_factor in precisions.items():
            for right_precision, right_factor in precisions.items():
                left_table = f"asof_boundary_{left_precision}.t"
                right_table = f"asof_boundary_{right_precision}.t"
                for side in ("left", "right"):
                    for operation in ("<", "<=", "=", ">=", ">"):
                        for grouped in (False, True):
                            for limit in (1, 3):
                                expected = self._asof_precision_expected(values, values, left_factor, right_factor,
                                                                         operation, limit, grouped)
                                source = (f"{left_table} a left asof join {right_table} b" if side == "left"
                                          else f"{right_table} b right asof join {left_table} a")
                                condition = f"a.t {operation} b.t"
                                if grouped:
                                    condition += " and a.grp=b.grp"
                                sql = (f"select a.rid, cast(b.t as bigint) from {source} on {condition} "
                                       f"jlimit {limit} order by a.rid, cast(b.t as bigint)")
                                tdSql.query(sql)
                                assert list(tdSql.queryResult) == expected, (sql, tdSql.queryResult, expected)
                                if not grouped and limit == 3:
                                    reverse = {"<": ">", "<=": ">=", "=": "=", ">=": "<=", ">": "<"}
                                    tdSql.query(sql.replace(condition, f"b.t {reverse[operation]} a.t"))
                                    assert list(tdSql.queryResult) == expected, tdSql.sql
                                    variants = [
                                        (f"(select t, rid, grp from {left_table} order by t desc limit 10000)",
                                         f"(select t, rid, grp from {right_table} order by t desc limit 10000)"),
                                        (f"(select x.t, x.rid, x.grp from {left_table} x join {left_table} y on x.ts=y.ts)",
                                         f"(select t, rid, grp from {right_table})"),
                                    ]
                                    for left_input, right_input in variants:
                                        derived = (f"{left_input} a left asof join {right_input} b" if side == "left"
                                                   else f"{right_input} b right asof join {left_input} a")
                                        derived_sql = sql.replace(source, derived)
                                        tdSql.query(derived_sql)
                                        assert list(tdSql.queryResult) == expected, (derived_sql, tdSql.queryResult, expected)
                                        if operation == ">=":
                                            tdSql.query(derived_sql.replace(f" on {condition}", ""))
                                            assert list(tdSql.queryResult) == expected, tdSql.sql
                                    left_unit = {"ms": "1a", "us": "1u", "ns": "1b"}[left_precision]
                                    right_unit = {"ms": "1a", "us": "1u", "ns": "1b"}[right_precision]
                                    truncated = sql.replace(left_table + " a", f"(select timetruncate(t, {left_unit}) t, rid, grp from {left_table}) a")
                                    truncated = truncated.replace(right_table + " b", f"(select timetruncate(t, {right_unit}) t, rid, grp from {right_table}) b")
                                    tdSql.query(truncated)
                                    assert list(tdSql.queryResult) == expected, (truncated, tdSql.queryResult, expected)
                                    for constant in (minimum, maximum):
                                        for constant_side in ("probe", "build"):
                                            probe_values = [constant] * len(values) if constant_side == "probe" else values
                                            build_values = [constant] * len(values) if constant_side == "build" else values
                                            constant_expected = self._asof_precision_expected(probe_values, build_values,
                                                                                              left_factor, right_factor, operation, limit)
                                            table = left_table if constant_side == "probe" else right_table
                                            alias = "a" if constant_side == "probe" else "b"
                                            constant_sql = sql.replace(f"{table} {alias}",
                                                                       f"(select cast({constant} as timestamp) t, rid, grp from {table}) {alias}")
                                            tdSql.query(constant_sql)
                                            assert list(tdSql.queryResult) == constant_expected, (constant_sql, tdSql.queryResult, constant_expected)

    def do_asof_precision_block_matrix(self):
        maximum = (1 << 63) - 1
        minimum = -(1 << 63)
        probes = [minimum, -1, 0, 1, maximum, None, 0, minimum, maximum]
        builds = [minimum] * 4103 + [0] * 8201 + [maximum] * 4103 + [None]
        primary_candidates = [1, 1000, 1000000, maximum // 1000000,
                              maximum // 1000000 + 1, maximum // 1000,
                              maximum // 1000 + 1]
        primary_values = {}
        precisions = {"ms": 1000000, "us": 1000, "ns": 1}
        for precision, factor in precisions.items():
            upper = {"ms": 30000000000000, "us": 30000000000000000, "ns": 9200000000000000000}[precision]
            primary_values[precision] = sorted({value for value in primary_candidates if value <= upper}
                                                | {1767225600000000000 // factor, upper})
            database = f"asof_blocks_{precision}"
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database} precision '{precision}' vgroups 1 buffer 3 keep 36500")
            tdSql.execute(f"create table {database}.p (ts timestamp, rid int)")
            tdSql.execute(f"insert into {database}.p values " + " ".join(
                f"('{value}', {index})" for index, value in enumerate(primary_values[precision])))
            with etool.data_write_log():
                for table, values in (("probe", probes), ("build", builds)):
                    tdSql.execute(f"create table {database}.{table} (ts timestamp, t timestamp, rid int)")
                    for start in range(0, len(values), 500):
                        rows = " ".join(
                            f"({index + 1000}, {'NULL' if value is None else chr(39) + str(value) + chr(39)}, {index})"
                            for index, value in enumerate(values[start:start + 500], start)
                        )
                        tdSql.execute(f"insert into {database}.{table} values {rows}")

        for left_precision, left_factor in precisions.items():
            for right_precision, right_factor in precisions.items():
                for side in ("left", "right"):
                    for operation in ("<", "<=", "=", ">=", ">"):
                        for limit in (3, 1024):
                            expected = self._asof_precision_expected(probes, builds, left_factor, right_factor,
                                                                     operation, limit)
                            left_input = f"asof_blocks_{left_precision}.probe"
                            right_input = f"asof_blocks_{right_precision}.build"
                            source = (f"{left_input} a left asof join {right_input} b" if side == "left"
                                      else f"{right_input} b right asof join {left_input} a")
                            sql = (f"select a.rid, cast(b.t as bigint) from {source} on a.t {operation} b.t "
                                   f"jlimit {limit} order by a.rid, cast(b.t as bigint)")
                            tdSql.query(sql)
                            assert list(tdSql.queryResult) == expected, (sql, len(tdSql.queryResult), len(expected))
                        expected = self._asof_precision_expected(primary_values[left_precision], primary_values[right_precision], left_factor,
                                                                 right_factor, operation, 3)
                        left_input = f"asof_blocks_{left_precision}.p"
                        right_input = f"asof_blocks_{right_precision}.p"
                        source = (f"{left_input} a left asof join {right_input} b" if side == "left"
                                  else f"{right_input} b right asof join {left_input} a")
                        sql = (f"select a.rid, cast(b.ts as bigint) from {source} on a.ts {operation} b.ts "
                               "jlimit 3 order by a.rid, cast(b.ts as bigint)")
                        tdSql.query(sql)
                        assert list(tdSql.queryResult) == expected, (sql, tdSql.queryResult, expected)
                        if operation == ">=":
                            tdSql.query(sql.replace(f" on a.ts {operation} b.ts", ""))
                            assert list(tdSql.queryResult) == expected, tdSql.sql

    def do_cross_precision_boundary_matrix(self):
        maximum = (1 << 63) - 1
        minimum = -(1 << 63)
        values = {None, minimum, maximum, -1000001, -1000000, -1000, -1, 0, 1, 1000, 1000000, 1000001}
        for factor in (1000, 1000000):
            boundary = maximum // factor
            for distance in (-1, 0, 1):
                values.add(boundary + distance)
                values.add(-boundary + distance)
        values = sorted(value for value in values if value is not None) + [None]
        precisions = {"ms": 1000000, "us": 1000, "ns": 1}
        for precision in precisions:
            database = f"join_boundary_{precision}"
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database} precision '{precision}' vgroups 1 buffer 3")
            tdSql.execute(f"create table {database}.t (ts timestamp, t timestamp, rid int)")
            rows = " ".join(
                f"('2026-01-01 00:00:00.{index:03d}', "
                f"{'NULL' if value is None else chr(39) + str(value) + chr(39)}, {index})"
                for index, value in enumerate(values)
            )
            tdSql.execute(f"insert into {database}.t values {rows}")

        for left_precision, left_factor in precisions.items():
            for right_precision, right_factor in precisions.items():
                left_table = f"join_boundary_{left_precision}.t"
                right_table = f"join_boundary_{right_precision}.t"
                tdLog.info(f"timestamp boundary matrix {left_precision}->{right_precision}")
                tdSql.query(
                    "select a.rid, b.rid, a.t=b.t, a.t<>b.t, a.t<b.t, a.t<=b.t, a.t>b.t, a.t>=b.t "
                    f"from {left_table} a cross join {right_table} b order by a.rid, b.rid"
                )
                tdSql.checkRows(len(values) ** 2)
                for left_index, left in enumerate(values):
                    for right_index, right in enumerate(values):
                        row = left_index * len(values) + right_index
                        if left is None or right is None:
                            expected = [None] * 6
                        else:
                            left_time = left * left_factor
                            right_time = right * right_factor
                            expected = [left_time == right_time, left_time != right_time,
                                        left_time < right_time, left_time <= right_time,
                                        left_time > right_time, left_time >= right_time]
                        for column, result in enumerate(expected, 2):
                            tdSql.checkData(row, column, result)

                for operation in ("=", "<>", "<", "<=", ">", ">="):
                    expected_count = 0
                    for left in values:
                        for right in values:
                            if left is None or right is None:
                                continue
                            comparison = (left * left_factor > right * right_factor) - (left * left_factor < right * right_factor)
                            expected_count += {"=": comparison == 0, "<>": comparison != 0,
                                               "<": comparison < 0, "<=": comparison <= 0,
                                               ">": comparison > 0, ">=": comparison >= 0}[operation]
                    tdSql.query(f"select count(*) from {left_table} a cross join {right_table} b where a.t{operation}b.t")
                    tdSql.checkData(0, 0, expected_count)

                for predicate in ("", " where t is not null", " where rid<0"):
                    right_values = [value for value in values if value is not None or not predicate]
                    if "rid<0" in predicate:
                        right_values = []
                    for quantifier in ("any", "all"):
                        operations = ("<", "<=", ">", ">=", "=", "<>")
                        expressions = ", ".join(f"a.t {operation} {quantifier} (select t from {right_table}{predicate})"
                                                for operation in operations)
                        tdSql.query(f"select a.rid, {expressions} from {left_table} a order by a.rid")
                        tdSql.checkRows(len(values))
                        for row, left in enumerate(values):
                            for column, operation in enumerate(operations, 1):
                                comparisons = []
                                for right in right_values:
                                    if left is None or right is None:
                                        comparisons.append(None)
                                    else:
                                        comparison = (left * left_factor > right * right_factor) - (left * left_factor < right * right_factor)
                                        comparisons.append({"=": comparison == 0, "<>": comparison != 0,
                                                            "<": comparison < 0, "<=": comparison <= 0,
                                                            ">": comparison > 0, ">=": comparison >= 0}[operation])
                                if quantifier == "any":
                                    expected = True if True in comparisons else (None if None in comparisons else False)
                                else:
                                    expected = False if False in comparisons else (None if None in comparisons else True)
                                tdSql.checkData(row, column, expected)

                zero_index = values.index(0)
                for selected in (minimum, maximum):
                    selected_index = values.index(selected)
                    for expression in (f"case when a.rid={selected_index} then b.t else a.t end",
                                       f"case a.rid when {selected_index} then b.t else a.t end",
                                       f"case when a.rid<0 then a.t when a.rid={selected_index} then b.t else a.t end"):
                        tdSql.query(f"select cast({expression} as bigint) from {left_table} a cross join {right_table} b "
                                    f"where a.rid={selected_index} and b.rid={zero_index}")
                        tdSql.checkRows(1)
                        tdSql.checkData(0, 0, 0)
                tdSql.query(f"select a.rid, case a.t when b.t then 1 else 0 end from {left_table} a cross join {right_table} b "
                            f"where b.rid={values.index(maximum)} order by a.rid")
                for row, value in enumerate(values):
                    tdSql.checkData(row, 1, int(value is not None and value * left_factor == maximum * right_factor))
                for function, selected in (("greatest", minimum), ("least", maximum)):
                    selected_index = values.index(selected)
                    tdSql.query(f"select cast({function}(a.t,b.t) as bigint) from {left_table} a cross join {right_table} b "
                                f"where a.rid={selected_index} and b.rid={zero_index}")
                    tdSql.checkRows(1)
                    tdSql.checkData(0, 0, 0)
                for selected, function in ((minimum, "least"), (maximum, "greatest")):
                    selected_index = values.index(selected)
                    query = (f"select cast({function}(a.t,b.t) as bigint) from {left_table} a cross join {right_table} b "
                             f"where a.rid={selected_index} and b.rid={zero_index}")
                    expected = selected * left_factor // min(left_factor, right_factor)
                    if expected < minimum or expected > maximum:
                        tdSql.error(query, expectedErrno=0x0112)
                    else:
                        tdSql.query(query)
                        tdSql.checkRows(1)
                        tdSql.checkData(0, 0, expected)

                maximum_index = values.index(maximum)
                tdSql.execute(f"use join_boundary_{right_precision}")
                for nullable in (False, True):
                    literal_list = f"{maximum}, 0" + (", NULL" if nullable else "")
                    tdSql.query(f"select a.rid, a.t in ({literal_list}), a.t not in ({literal_list}) from {left_table} a order by a.rid")
                    for row, value in enumerate(values):
                        matched = value in (0, maximum)
                        expected = True if matched else (None if nullable or value is None else False)
                        tdSql.checkData(row, 1, expected)
                        tdSql.checkData(row, 2, None if expected is None else not expected)

                for value in (None, minimum, -1000001, 1000001, maximum):
                    value_index = values.index(value)
                    expressions = ("case when a.rid>=0 then a.t else b.t end",
                                   "case when b.rid<0 then b.t else a.t end",
                                   "case a.rid when -1 then b.t else a.t end")
                    for expression in expressions:
                        query = (f"select cast({expression} as bigint) from {left_table} a cross join {right_table} b "
                                 f"where a.rid={value_index} and b.rid={zero_index}")
                        expected = None if value is None else value * left_factor // min(left_factor, right_factor)
                        if expected is not None and not minimum <= expected <= maximum:
                            tdSql.error(query, expectedErrno=0x0112)
                        else:
                            tdSql.query(query)
                            tdSql.checkRows(1)
                            tdSql.checkData(0, 0, expected)
                    query = (f"select cast(t as bigint) from (select t from {left_table} where rid={value_index} "
                             f"union all select t from {right_table} where rid={zero_index})")
                    if expected is not None and not minimum <= expected <= maximum:
                        tdSql.error(query, expectedErrno=0x060B)
                    else:
                        tdSql.query(query)
                        assert sorted(tdSql.queryResult, key=repr) == sorted([(expected,), (0,)], key=repr)

                expressions = ", ".join(f"a.t {operation} (select t from {right_table} where rid={maximum_index})"
                                        for operation in ("=", "<>", "<", "<=", ">", ">="))
                tdSql.query(f"select a.rid, {expressions} from {left_table} a order by a.rid")
                tdSql.checkRows(len(values))
                for row, left in enumerate(values):
                    if left is None:
                        expected = [None] * 6
                    else:
                        comparison = (left * left_factor > maximum * right_factor) - (left * left_factor < maximum * right_factor)
                        expected = [comparison == 0, comparison != 0, comparison < 0,
                                    comparison <= 0, comparison > 0, comparison >= 0]
                    for column, result in enumerate(expected, 1):
                        tdSql.checkData(row, column, result)

                units = {"1w": 604800000000000, "1d": 86400000000000, "1h": 3600000000000,
                         "1m": 60000000000, "1s": 1000000000, "1a": 1000000, "1u": 1000, "1b": 1}
                tdSql.execute("use join_boundary_ns")
                for unit, divisor in units.items():
                    if divisor < max(left_factor, right_factor):
                        tdSql.error(f"select timediff(a.t,b.t,{unit}) from {left_table} a cross join {right_table} b",
                                    expectedErrno=0x280b)
                        continue
                    expected_rows = []
                    overflow_indices = []
                    for value_index, value in enumerate(values):
                        expected_difference = None
                        if value is not None:
                            difference = value * (left_factor - right_factor)
                            expected_difference = (abs(difference) // divisor) * (1 if difference >= 0 else -1)
                        if expected_difference is not None and not minimum <= expected_difference <= maximum:
                            overflow_indices.append(value_index)
                        else:
                            expected_rows.append((value_index, expected_difference))
                    valid_indices = ",".join(str(row[0]) for row in expected_rows)
                    query = (f"select a.rid, timediff(a.t,b.t,{unit}) from {left_table} a join {right_table} b "
                             "on a.rid=b.rid")
                    tdSql.query(f"{query} where a.rid in ({valid_indices}) order by a.rid")
                    assert tdSql.queryResult == expected_rows
                    if overflow_indices:
                        tdSql.error(f"{query} where a.rid={overflow_indices[0]}", expectedErrno=0x0112)
                    for left_index, right_index in ((values.index(minimum), maximum_index),
                                                    (maximum_index, values.index(minimum))):
                        difference = values[left_index] * left_factor - values[right_index] * right_factor
                        expected_difference = (abs(difference) // divisor) * (1 if difference >= 0 else -1)
                        query = (f"select timediff(a.t,b.t,{unit}) from {left_table} a cross join {right_table} b "
                                 f"where a.rid={left_index} and b.rid={right_index}")
                        if not minimum <= expected_difference <= maximum:
                            tdSql.error(query, expectedErrno=0x0112)
                        else:
                            tdSql.query(query)
                            tdSql.checkData(0, 0, expected_difference)

                for nullable in (False, True):
                    predicate = "" if nullable else " where t is not null"
                    tdSql.query(
                        f"select a.rid, a.t in (select t from {right_table}{predicate}), "
                        f"a.t not in (select t from {right_table}{predicate}) "
                        f"from {left_table} a order by a.rid"
                    )
                    tdSql.checkRows(len(values))
                    right_times = {value * right_factor for value in values if value is not None}
                    for row, value in enumerate(values):
                        matched = value is not None and value * left_factor in right_times
                        expected = True if matched else (None if nullable or value is None else False)
                        tdSql.checkData(row, 1, expected)
                        tdSql.checkData(row, 2, None if expected is None else not expected)

                    tdSql.query(f"select a.rid from {left_table} a where a.t in (select t from {right_table}{predicate}) order by a.rid")
                    assert tdSql.queryResult == [(index,) for index, value in enumerate(values)
                                                  if value is not None and value * left_factor in right_times]

                tdSql.query(
                    f"select a.t in (select t from {right_table} where rid<0), "
                    f"a.t not in (select t from {right_table} where rid<0) from {left_table} a"
                )
                for row in range(len(values)):
                    tdSql.checkData(row, 0, False)
                    tdSql.checkData(row, 1, True)

                matches = [(left_index, right_index, left, right)
                           for left_index, left in enumerate(values)
                           for right_index, right in enumerate(values)
                           if left is not None and right is not None and left * left_factor == right * right_factor]
                for compound in (False, True):
                    condition = "a.t=b.t" + (" and a.rid=b.rid" if compound else "")
                    expected_matches = [match for match in matches if not compound or match[0] == match[1]]
                    for join_type in ("inner", "left", "right", "full"):
                        expected_rows = list(expected_matches)
                        if join_type in ("left", "full"):
                            matched_left = {match[0] for match in expected_matches}
                            expected_rows.extend((index, None, value, None) for index, value in enumerate(values)
                                                 if index not in matched_left)
                        if join_type in ("right", "full"):
                            matched_right = {match[1] for match in expected_matches}
                            expected_rows.extend((None, index, None, value) for index, value in enumerate(values)
                                                 if index not in matched_right)
                        query = (
                            "select /*+ hash_join() */ a.rid, b.rid, cast(a.t as bigint), cast(b.t as bigint) "
                            f"from {left_table} a {join_type} join {right_table} b on {condition}"
                        )
                        tdSql.query("explain " + query)
                        assert any("algo=Hash" in str(plan) for plan in tdSql.queryResult), tdSql.queryResult
                        tdSql.query(query)
                        actual = sorted(tdSql.queryResult, key=repr)
                        assert actual == sorted(expected_rows, key=repr), (query, actual, expected_rows)
                        merge_condition = "timetruncate(a.ts,1d)=timetruncate(b.ts,1d) and " + condition
                        merge_query = query.replace("hash_join()", "merge_join()").replace(f"on {condition}", f"on {merge_condition}")
                        tdSql.query("explain " + merge_query)
                        assert any("algo=Merge" in str(plan) for plan in tdSql.queryResult), tdSql.queryResult
                        tdSql.query(merge_query)
                        assert sorted(tdSql.queryResult, key=repr) == sorted(expected_rows, key=repr), merge_query

                for join_type in ("semi", "anti"):
                    query = (f"select /*+ hash_join() */ a.rid, cast(a.t as bigint) from {left_table} a "
                             f"left {join_type} join {right_table} b on a.t=b.t order by a.rid")
                    matched_left = {match[0] for match in matches}
                    expected_rows = [(index, value) for index, value in enumerate(values)
                                     if (index in matched_left) == (join_type == "semi")]
                    tdSql.query(query)
                    assert tdSql.queryResult == expected_rows, (query, tdSql.queryResult, expected_rows)

                tdSql.query(f"select a.rid, b.rid from {left_table} a join {right_table} b on a.ts=b.ts order by a.rid")
                assert tdSql.queryResult == [(index, index) for index in range(len(values))]

                for operation in ("=", "<>", "<", "<=", ">", ">="):
                    statement = self.conn.statement2(f"select count(*) from {left_table} a cross join {right_table} b "
                                                     f"where a.t {operation} ? and b.rid=0")
                    try:
                        for bound in (minimum, -9500000000000, 9500000000000, maximum, None):
                            parameters = bind2.new_stmt2_binds(1)
                            parameters[0].timestamp([bound])
                            bindings = bind2.new_bindv(1, None, None, [parameters])
                            taos_stmt2_bind_param(statement._stmt2, bindings.get_address(), -1)
                            statement.execute()
                            actual = statement.result().fetch_all()
                            parameter_factor = (1000000 if abs(bound) < 10000000000000 else
                                                (1000 if abs(bound) < 10000000000000000 else 1)) if bound is not None else 1
                            expected_count = 0
                            for value in values:
                                if value is None or bound is None:
                                    continue
                                comparison = (value * left_factor > bound * parameter_factor) - (value * left_factor < bound * parameter_factor)
                                expected_count += {"=": comparison == 0, "<>": comparison != 0,
                                                   "<": comparison < 0, "<=": comparison <= 0,
                                                   ">": comparison > 0, ">=": comparison >= 0}[operation]
                            assert actual == [(expected_count,)], (left_precision, right_precision, operation, bound, actual, expected_count)
                    finally:
                        statement.close()

                    tdSql.query(f"select cast(ts as bigint) from {left_table} order by rid")
                    primary_values = [row[0] for row in tdSql.queryResult]
                    statement = self.conn.statement2(f"select count(*) from {left_table} a cross join {right_table} b "
                                                     f"where a.ts {operation} ? and b.rid=0")
                    try:
                        for parameter_factor in precisions.values():
                            bound = primary_values[zero_index] * left_factor // parameter_factor
                            parameters = bind2.new_stmt2_binds(1)
                            parameters[0].timestamp([bound])
                            bindings = bind2.new_bindv(1, None, None, [parameters])
                            taos_stmt2_bind_param(statement._stmt2, bindings.get_address(), -1)
                            statement.execute()
                            actual = statement.result().fetch_all()
                            expected_count = 0
                            for value in primary_values:
                                comparison = (value * left_factor > bound * parameter_factor) - (value * left_factor < bound * parameter_factor)
                                expected_count += {"=": comparison == 0, "<>": comparison != 0,
                                                   "<": comparison < 0, "<=": comparison <= 0,
                                                   ">": comparison > 0, ">=": comparison >= 0}[operation]
                            assert actual == [(expected_count,)], (left_precision, right_precision, operation, bound, actual, expected_count)
                    finally:
                        statement.close()

        repeated_rows = 8201
        for precision, factor in precisions.items():
            table = f"join_boundary_{precision}.t"
            tdSql.execute(f"delete from {table}")
            for start in range(0, repeated_rows, 500):
                rows = []
                for index in range(start, min(start + 500, repeated_rows)):
                    value = values[index % len(values)]
                    timestamp = 1767312000 * (1000000000 // factor) + index
                    rows.append(f"({timestamp}, {'NULL' if value is None else chr(39) + str(value) + chr(39)}, {index})")
                tdSql.execute(f"insert into {table} values " + " ".join(rows))
        for left_precision, left_factor in precisions.items():
            for right_precision, right_factor in precisions.items():
                left_table = f"join_boundary_{left_precision}.t"
                right_table = f"join_boundary_{right_precision}.t"
                expected_matches = [index for index in range(repeated_rows)
                                    if values[index % len(values)] is not None and
                                    values[index % len(values)] * left_factor == values[index % len(values)] * right_factor]
                tdSql.query(f"select /*+ hash_join() */ a.rid from {left_table} a join {right_table} b "
                            "on a.t=b.t and a.rid=b.rid order by a.rid")
                assert tdSql.queryResult == [(index,) for index in expected_matches]
                right_times = {value * right_factor for value in values if value is not None}
                expected_in = [index for index in range(repeated_rows)
                               if values[index % len(values)] is not None and
                               values[index % len(values)] * left_factor in right_times]
                tdSql.query(f"select a.rid from {left_table} a where a.t in (select t from {right_table}) order by a.rid")
                assert tdSql.queryResult == [(index,) for index in expected_in]
        for precision in precisions:
            tdSql.execute(f"drop database join_boundary_{precision}")

    def do_timestamp_precision_matrix(self, scenario):
        scenarios = {
            "comparison_equality_join": self.do_cross_precision_boundary_matrix,
            "asof_boundary": self.do_asof_precision_boundary_matrix,
            "asof_block": self.do_asof_precision_block_matrix,
        }
        scenarios[scenario]()

    @pytest.mark.parametrize("scenario", ("comparison_equality_join", "asof_boundary", "asof_block"))
    def test_cross_precision_boundary_matrix(self, scenario):
        """统一验证九对时间精度下的比较、普通 JOIN 与 ASOF JOIN 边界。

        1. 使用 Python 任意精度整数验证九对精度的六种比较及正负极值、换算边界和余数。
        2. 验证 IN、NOT IN、ANY、ALL 的空集、非 NULL 与 NULL 三值逻辑。
        3. 验证 Hash/Merge 单键与复合键、内外连接、semi/anti、原始值输出及同精度行为。
        4. 验证标量子查询广播、TIMEDIFF 单位及 GREATEST/LEAST 的溢出分支选择。
        5. 验证 CASE、UNION、字面量 IN，以及跨块重复键。
        6. 验证 STMT2 显式 TIMESTAMP 绑定、重绑、NULL 和主时间范围。
        7. 验证 ASOF 左右连接、五种时间谓词、分组、JLIMIT 1/3、重复键和 NULL。
        8. 验证 ASOF 反向谓词、降序投影、嵌套 JOIN、默认时间键、TIMETRUNCATE 和两侧极值常量。
        9. 验证 ASOF 跨块极值组、8201 个相等键、JLIMIT 3/1024 及升纳秒越界的合法主时间。

        Catalog:
            - Query:Join

        Since: v3.4.4.0

        Labels: common, ci

        Jira: https://project.feishu.cn/taosdata_td/defect/detail/7194318749

        History:
            - 2026-12-03 wpan 创建跨精度边界矩阵
            - 2026-12-04 wpan 将 ASOF 边界与跨块场景纳入统一参数化矩阵
        """
        self.do_timestamp_precision_matrix(scenario)

    def _check_desc_order(self, col_idx=0):
        assert tdSql.queryRows > 0, "no rows returned; cannot validate DESC order"
        prev_ts = None
        for i in range(tdSql.queryRows):
            cur_ts = tdSql.getData(i, col_idx)
            if prev_ts is not None:
                assert cur_ts <= prev_ts, (
                    f"Row {i}: ts={cur_ts} > prev ts={prev_ts}, not DESC order"
                )
            prev_ts = cur_ts

    def _check_asc_order(self, col_idx=0):
        assert tdSql.queryRows > 0, "no rows returned; cannot validate ASC order"
        prev_ts = None
        for i in range(tdSql.queryRows):
            cur_ts = tdSql.getData(i, col_idx)
            if prev_ts is not None:
                assert cur_ts >= prev_ts, (
                    f"Row {i}: ts={cur_ts} < prev ts={prev_ts}, not ASC order"
                )
            prev_ts = cur_ts

    # ══════════════════════════════════════════════════════════════════════════
    # Data preparation helpers
    # ══════════════════════════════════════════════════════════════════════════

    def _prepare_tcol_data(self):
        """Create DB_TCOL with stable stb(ts, t_col timestamp, val) + ct1/ct2."""
        tdSql.execute(f"drop database if exists {DB_TCOL};")
        tdSql.execute(f"create database {DB_TCOL} vgroups 2;")
        tdSql.execute(f"use {DB_TCOL};")
        tdSql.execute(
            "create stable stb (ts timestamp, t_col timestamp, val int) tags(g int);"
        )
        tdSql.execute("create table ct1 using stb tags(1);")
        tdSql.execute("create table ct2 using stb tags(2);")
        # ct1: 4 rows, t_col has a duplicate (10:00 appears at row 0 and row 3)
        tdSql.execute(
            "insert into ct1 values "
            "('2024-01-01 00:00:00', '2024-01-01 10:00:00', 1) "
            "('2024-01-01 01:00:00', '2024-01-01 11:00:00', 2) "
            "('2024-01-01 02:00:00', '2024-01-01 12:00:00', 3) "
            "('2024-01-01 03:00:00', '2024-01-01 10:00:00', 4);"
        )
        # ct2: 4 rows, t_col partially overlaps ct1
        tdSql.execute(
            "insert into ct2 values "
            "('2024-01-01 00:00:00', '2024-01-01 10:00:00', 10) "
            "('2024-01-01 01:00:00', '2024-01-01 11:00:00', 20) "
            "('2024-01-01 02:00:00', '2024-01-01 13:00:00', 30) "
            "('2024-01-01 04:00:00', '2024-01-01 12:00:00', 40);"
        )

    def _prepare_sort_data(self):
        """Create DB_SORT with stb1(ts, val) + ct1/ct2/ct3 (3 vgroup child tables)
        and regular tables t1/t2.  Timestamps span UTC/local day boundary."""
        tdSql.execute(f"drop database if exists {DB_SORT};")
        tdSql.execute(f"create database {DB_SORT} vgroups 2;")
        tdSql.execute(f"use {DB_SORT};")
        tdSql.execute(
            "create stable stb1 (ts timestamp, val int) tags(t1 int);"
        )
        tdSql.execute("create table ct1 using stb1 tags(1);")
        tdSql.execute("create table ct2 using stb1 tags(2);")
        tdSql.execute("create table ct3 using stb1 tags(3);")
        # ct1: 5 rows
        tdSql.execute(
            "insert into ct1 values "
            "('2024-01-01 00:00:00', 1) "
            "('2024-01-01 06:00:00', 2) "
            "('2024-01-01 12:00:00', 3) "
            "('2024-01-01 18:00:00', 4) "
            "('2024-01-02 00:00:00', 5);"
        )
        # ct2: 5 rows offset by 3h
        tdSql.execute(
            "insert into ct2 values "
            "('2024-01-01 03:00:00', 10) "
            "('2024-01-01 09:00:00', 20) "
            "('2024-01-01 15:00:00', 30) "
            "('2024-01-01 21:00:00', 40) "
            "('2024-01-02 06:00:00', 50);"
        )
        # ct3: 5 rows offset by 1h
        tdSql.execute(
            "insert into ct3 values "
            "('2024-01-01 01:00:00', 100) "
            "('2024-01-01 07:00:00', 200) "
            "('2024-01-01 13:00:00', 300) "
            "('2024-01-01 19:00:00', 400) "
            "('2024-01-02 03:00:00', 500);"
        )
        # regular tables
        tdSql.execute("create table t1 (ts timestamp, val int);")
        tdSql.execute("create table t2 (ts timestamp, val int);")
        tdSql.execute(
            "insert into t1 values "
            "('2024-01-01 00:00:00', 1) "
            "('2024-01-01 06:00:00', 2) "
            "('2024-01-01 12:00:00', 3) "
            "('2024-01-01 18:00:00', 4) "
            "('2024-01-02 00:00:00', 5);"
        )
        tdSql.execute(
            "insert into t2 values "
            "('2024-01-01 03:00:00', 10) "
            "('2024-01-01 09:00:00', 20) "
            "('2024-01-01 15:00:00', 30) "
            "('2024-01-01 21:00:00', 40) "
            "('2024-01-02 06:00:00', 50);"
        )

    def _daily_join_count(self, left_flag=None, right_flag=None):
        from collections import Counter

        def keys(flag):
            suffix = "" if flag is None else f", {flag}"
            tdSql.query(f"select timetruncate(ts, 1d{suffix}) from stb1")
            return Counter(row[0] for row in tdSql.queryResult if row[0] is not None)

        left = keys(left_flag)
        right = keys(right_flag)
        return sum(count * right.get(key, 0) for key, count in left.items())

    def _check_col(self, sql, col, expected):
        """Run sql, assert column `col` equals `expected` and the row count."""
        tdSql.query(sql)
        tdSql.checkRows(len(expected))
        for row, value in enumerate(expected):
            tdSql.checkData(row, col, value)

    def _prepare_cross_precision_data(self):
        """Create two databases with different timestamp precision for cross-precision join."""
        tdSql.execute(f"drop database if exists {DB_CROSS_MS};")
        tdSql.execute(f"drop database if exists {DB_CROSS_US};")
        tdSql.execute(f"create database {DB_CROSS_MS} vgroups 2 precision 'ms';")
        tdSql.execute(f"create database {DB_CROSS_US} vgroups 2 precision 'us';")
        tdSql.execute(f"use {DB_CROSS_MS};")
        tdSql.execute("create table t_ms (ts timestamp, val int);")
        tdSql.execute(
            "insert into t_ms values "
            "('2024-01-01 00:00:00.000', 10) "
            "('2024-01-01 06:00:00.000', 30) "
            "('2024-01-02 00:00:00.000', 20);"
        )
        tdSql.execute(f"use {DB_CROSS_US};")
        tdSql.execute("create table t_us (ts timestamp, val int);")
        tdSql.execute(
            "insert into t_us values "
            "('2024-01-01 00:00:00.000000', 20) "
            "('2024-01-01 06:00:00.000000', 10) "
            "('2024-01-02 00:00:00.000000', 30);"
        )

    # ══════════════════════════════════════════════════════════════════════════
    # A. Baseline: standard ts join (always works)
    # ══════════════════════════════════════════════════════════════════════════

    def test_A1_inner_join_on_ts(self):
        """Baseline: INNER JOIN ON a.ts = b.ts

        Verify that an inner join on primary timestamps returns three matching rows.

        Since: v3.0.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from ct1 a join ct2 b on a.ts = b.ts;"
        )
        tdSql.checkRows(3)

    def test_A2_left_join_on_ts(self):
        """Baseline: LEFT JOIN ON a.ts = b.ts

        Verify that a left join on primary timestamps preserves all four left rows.

        Since: v3.0.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from ct1 a left join ct2 b on a.ts = b.ts;"
        )
        tdSql.checkRows(4)

    def test_A3_full_join_on_ts(self):
        """Baseline: FULL JOIN ON a.ts = b.ts

        Verify that a full join on primary timestamps returns five rows including unmatched inputs.

        Since: v3.0.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from ct1 a full join ct2 b on a.ts = b.ts;"
        )
        tdSql.checkRows(5)

    def test_A4_asof_join_on_ts(self):
        """Baseline: LEFT ASOF JOIN ON a.ts >= b.ts

        Verify that an ASOF join on primary timestamps returns four left-side rows.

        Since: v3.0.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from ct1 a left asof join ct2 b on a.ts >= b.ts;"
        )
        tdSql.checkRows(4)

    def test_A5_window_join_on_ts(self):
        """Baseline: LEFT WINDOW JOIN (default, no ON condition)

        Verify that a one-hour window on either side of each timestamp returns nine rows.

        Since: v3.0.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from ct1 a left window join ct2 b "
            "window_offset(-1h, 1h);"
        )
        tdSql.checkRows(9)

    # ══════════════════════════════════════════════════════════════════════════
    # B. Table-to-table join with t_col as sole primary condition — all rejected
    # ══════════════════════════════════════════════════════════════════════════

    def test_B1_inner_join_on_tcol_supported(self):
        """INNER JOIN ON a.t_col = b.t_col — supported

        Verify that an inner equi-join on ordinary timestamp columns returns four rows.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from ct1 a join ct2 b on a.t_col = b.t_col;"
        )
        tdSql.checkRows(4)

    def test_B2_left_join_on_tcol_supported(self):
        """LEFT JOIN ON a.t_col = b.t_col — supported

        Verify that a left equi-join on ordinary timestamp columns returns four rows.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from ct1 a left join ct2 b on a.t_col = b.t_col;"
        )
        tdSql.checkRows(4)

    def test_B3_asof_join_on_tcol(self):
        """ASOF JOIN matches the nearest event timestamp.

        Check event-time comparisons and additional equality conditions.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        left = "select a.val, b.val from ct1 a left asof join ct2 b on "
        right = "select a.val, b.val from ct1 a right asof join ct2 b on "
        for cond, expected in (
            ("a.t_col >= b.t_col", (10, 20, 40, 10)),
            ("b.t_col < a.t_col", (None, 10, 20, None)),
            ("a.t_col <= b.t_col", (10, 20, 40, 10)),
            ("a.t_col > b.ts", (40, 40, 40, 40)),
            # a.val=3 and b.val=40 share t_col, but b.ts is later than a.ts.
            ("a.t_col = b.t_col", (10, 20, 40, 10)),
        ):
            self._check_col(left + cond + " order by a.val", 1, expected)
        self._check_col(right + "a.t_col > b.t_col order by b.val", 0,
                        (2, 3, None, None))
        tdSql.query(right + "b.t_col = a.t_col jlimit 2 order by b.val, a.val")
        assert list(tdSql.queryResult) == [
            (1, 10), (4, 10), (2, 20), (None, 30), (3, 40),
        ]
        tdSql.query(left + "a.t_col >= b.t_col jlimit 2 "
                    "where a.ts = '2024-01-01 02:00:00' order by b.val")
        assert list(tdSql.queryResult) == [(3, 20), (3, 40)]

        tdSql.execute(
            "insert into ct2 values "
            "('2024-01-01 05:00:00', '2024-01-01 11:30:00', 2) "
            "('2024-01-01 06:00:00', '2024-01-01 12:00:00', 3)"
        )
        for condition in ("a.t_col = b.t_col and a.val = b.val",
                          "a.val = b.val and b.t_col = a.t_col"):
            self._check_col(left + condition + " order by a.val", 1,
                            (None, None, 3, None))
        self._check_col(left + "a.t_col <= b.t_col and a.val = b.val "
                        "order by a.val", 1, (None, 2, 3, None))

    def do_asof_time_equality(self):
        self._prepare_tcol_data()
        base = 1704067200000
        for table, count in (("eq_l", 2), ("eq_r", 3)):
            tdSql.execute(f"create table {table} "
                          "(ts timestamp, et timestamp, g int, v int)")
            rows = [f"({base + i}, {base}, 1, {i})"
                    for i in range(1, count + 1)]
            rows.extend((
                f"({base + 4}, NULL, 1, 4)",
                f"({base + 5}, {base}, NULL, 5)",
                f"({base + 6}, {base}, {count}, 6)",
            ))
            tdSql.execute(f"insert into {table} values " + " ".join(rows))

        for side, driver, matches, count in (
            ("left", "a", 2, 3),
            ("right", "b", 3, 2),
        ):
            other = "b" if driver == "a" else "a"
            for limit in (None, 0, 1, 2, 4):
                limit_sql = "" if limit is None else f"jlimit {limit}"
                results = []
                for condition in ("a.et = b.et and a.g = b.g",
                                  "b.g = a.g and b.et = a.et"):
                    tdSql.query(
                        f"select {driver}.v, {other}.v from eq_l a "
                        f"{side} asof join eq_r b on {condition} {limit_sql} "
                        f"order by {driver}.v, {other}.v"
                    )
                    rows = list(tdSql.queryResult)
                    results.append(rows)
                    if limit == 0:
                        assert rows == []
                        continue

                    expected_count = min(count, limit or 1)
                    for value in range(1, matches + 1):
                        matched = [b for a, b in rows if a == value]
                        assert len(matched) == expected_count, (limit, rows)
                        assert len(set(matched)) == expected_count, rows
                        assert all(b in range(1, count + 1) for b in matched)
                    assert rows[-3:] == [(4, None), (5, None), (6, None)]
                    assert len(rows) == matches * expected_count + 3

                if limit is not None and limit >= count:
                    assert results[0] == results[1], (side, limit, results)

        tdSql.query(
            "select a.v, b.v from (select et, v from eq_l order by et desc) a "
            "left asof join (select et, v from eq_r order by et desc) b "
            "on a.et = b.et jlimit 5 where a.v in (4, 5) order by a.v, b.v"
        )
        assert list(tdSql.queryResult) == [
            (4, None), (5, 1), (5, 2), (5, 3), (5, 5), (5, 6),
        ]

        tdSql.execute(f"insert into eq_r values ({base}, {base}, 1, 7)")
        for source in ("eq_l a left asof join eq_r b",
                       "eq_r b right asof join eq_l a"):
            for condition in ("a.et = b.ts and a.g = b.g",
                              "b.g = a.g and b.ts = a.et"):
                sql = (f"select a.v, b.v from {source} on {condition} "
                       "order by a.v")
                tdSql.query(sql)
                assert list(tdSql.queryResult) == [
                    (1, 7), (2, 7), (4, None), (5, None), (6, None),
                ], sql

    def test_asof_time_equality(self):
        """Match one time equality with ordinary equality filters

        1. Check both LEFT and RIGHT ASOF with nullable equality columns.
        2. Verify matched rows, unmatched rows and per-row JLIMIT.
        3. Check descending inputs with NULLs in the time column.
        4. Match an ordinary timestamp against the matching-side primary key.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci
        """
        self.do_asof_time_equality()

    def do_asof_minimum_time_key(self):
        tdSql.prepare(dbname="asof_minimum_time_key", vgroups=1)
        for table in ("min_l", "min_r"):
            tdSql.execute(f"create table {table} "
                          "(ts timestamp, et timestamp, v int, g int)")
        base = 1704067200000
        minimum = "'-9223372036854775808'"
        tdSql.execute(f"insert into min_l values ({base}, {minimum}, 1, 1) "
                      f"({base + 1}, {minimum}, 2, 1) ({base + 2}, 0, 3, 1)")
        tdSql.execute(f"insert into min_r values ({base}, 0, 10, 1)")
        sources = ("min_l l left asof join min_r r",
                   "min_r r right asof join min_l l")
        for source in sources:
            tdSql.query(f"select l.v, r.v from {source} "
                        "on l.et = r.et order by l.v")
            assert list(tdSql.queryResult) == [(1, None), (2, None), (3, 10)]

        tdSql.execute(f"insert into min_r values "
                      f"({base + 1}, {minimum}, 11, 1)")
        for source in sources:
            sql = f"select l.v, r.v from {source} on "
            for operator, expected in (
                ("=", [(1, 11), (2, 11), (3, 10)]),
                (">=", [(1, 11), (2, 11), (3, 10)]),
                (">", [(1, None), (2, None), (3, 11)]),
                ("<=", [(1, 11), (2, 11), (3, 10)]),
                ("<", [(1, 10), (2, 10), (3, None)]),
            ):
                tdSql.query(sql + f"l.et {operator} r.et order by l.v")
                assert list(tdSql.queryResult) == expected, operator
            tdSql.query(sql + "l.et <= r.et jlimit 2 order by l.v, r.v")
            assert list(tdSql.queryResult) == [
                (1, 10), (1, 11), (2, 10), (2, 11), (3, 10),
            ]

        tdSql.execute(f"insert into min_l values "
                      f"({base + 3}, {minimum}, 4, 2)")
        tdSql.execute(f"insert into min_r values "
                      f"({base + 2}, {minimum}, 12, 2) ({base + 3}, 0, 20, 2)")
        for source in sources:
            sql = f"select l.v, r.v from {source} on l.g = r.g and "
            for operator, expected in (
                ("=", [(1, 11), (2, 11), (3, 10), (4, 12)]),
                (">=", [(1, 11), (2, 11), (3, 10), (4, 12)]),
                ("<", [(1, 10), (2, 10), (3, None), (4, 20)]),
            ):
                tdSql.query(sql + f"l.et {operator} r.et order by l.v")
                assert list(tdSql.queryResult) == expected, operator

        pairs = [(1,), (1,), (2,), (2,), (3,), (3,), (4,), (4,)]
        for join, expected in (
            ("inner join", pairs),
            ("full join", pairs),
            ("left semi join", [(1,), (2,), (3,), (4,)]),
            ("left anti join", []),
        ):
            tdSql.query("select /*+ MERGE_JOIN() */ a.v from "
                        "(select et as ts, v from min_l order by et) a "
                        f"{join} (select et as ts, v from min_r order by et) b "
                        "on a.ts = b.ts order by a.v")
            assert list(tdSql.queryResult) == expected, join

    def test_asof_minimum_time_key(self):
        """Treat the minimum TIMESTAMP as a real merge JOIN time key

        Check all five comparisons, JLIMIT, and cache reuse across groups
        in LEFT and RIGHT ASOF joins, plus projected keys in other merge joins.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci
        """
        self.do_asof_minimum_time_key()

    def do_asof_single_time_condition(self):
        self._prepare_tcol_data()
        base = 1704067200000
        tdSql.execute("create table range_l (ts timestamp, et timestamp, "
                      "v int, g int)")
        tdSql.execute("create table range_r (ts timestamp, v int primary key, "
                      "et timestamp, g int)")
        tdSql.execute(f"insert into range_l values ({base + 10}, {base + 5}, "
                      f"1, 1) ({base + 12}, {base + 7}, 2, NULL) "
                      f"({base + 8}, {base + 5}, 3, 1)")
        tdSql.execute(f"insert into range_r values ({base + 5}, 70, "
                      f"{base + 7}, 1) ({base + 5}, 90, {base + 9}, 2) "
                      f"({base + 6}, 100, {base + 10}, 1) "
                      f"({base + 7}, 130, {base + 13}, NULL) "
                      f"({base + 7}, 110, {base + 11}, NULL)")

        for condition in ("a.ts >= b.et", "b.et <= a.ts"):
            for side, driver, expected in (
                ("left", "a", [(1, 100), (2, 110), (3, 70)]),
                ("right", "b", [(3, 70), (1, 90), (1, 100),
                                (2, 110), (None, 130)]),
            ):
                sql = (f"select a.v, b.v from range_l a {side} asof join "
                       f"range_r b on {condition}")
                tdSql.query(f"{sql} order by {driver}.v")
                assert list(tdSql.queryResult) == expected, sql

            sql = ("select a.v, b.v from range_l a left asof join "
                   f"range_r b on {condition}")
            tdSql.query(f"{sql} jlimit 2 order by a.v, b.v")
            assert list(tdSql.queryResult) == [
                (1, 90), (1, 100), (2, 100), (2, 110), (3, 70),
            ]
            tdSql.query(f"{sql} and a.g = b.g order by a.v")
            assert list(tdSql.queryResult) == [(1, 100), (2, None), (3, 70)]

        for source in ("range_l a left asof join range_r b",
                       "range_r b right asof join range_l a"):
            tdSql.query(f"select a.v, b.v from {source} "
                        "on a.g = b.g order by a.v")
            assert list(tdSql.queryResult) == [(1, 100), (2, None), (3, 100)]

        for side in ("left", "right"):
            sql = (f"select a.v, b.v from range_l a {side} asof join "
                   "range_r b on ")
            for condition in (
                "a.et = b.et and a.ts = b.ts",
                "a.ts = b.ts and a.ts = b.ts",
                "a.ts >= b.et and a.et = b.ts",
                "a.et = b.ts and b.et <= a.ts",
                "a.et >= b.et and a.ts > b.ts",
                "a.g = b.g and (a.ts = b.ts and a.et < b.et)",
                "a.ts = b.et and a.et = b.ts",
                "a.ts = b.ts and timetruncate(a.ts, 1s) = "
                "timetruncate(b.ts, 1s)",
            ):
                tdSql.error(sql + condition, expectedErrno=0x0733)

    def test_asof_single_time_condition(self):
        """Allow at most one ASOF time comparison

        1. Check both join directions with a single time inequality.
        2. Verify ordinary equality grouping, JLIMIT and default matching.
        3. Reject multiple time comparisons with any combination of operators.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci
        """
        self.do_asof_single_time_condition()

    def do_asof_projected_time_keys(self):
        self._prepare_tcol_data()
        base = 1704067200000
        for table in ("projected_l", "projected_r"):
            tdSql.execute(
                f"create table {table} (ts timestamp, et timestamp, v int)"
            )
        tdSql.execute(f"insert into projected_l values "
                      f"({base + 10}, {base + 5}, 1) ({base + 11}, NULL, 2)")
        tdSql.execute(f"insert into projected_r values "
                      f"({base + 1}, {base + 5}, 10) "
                      f"({base + 20}, {base + 6}, 20)")
        for source in ("{left} q left asof join projected_r r",
                       "projected_r r right asof join {left} q"):
            for expression, operator, expected in (
                ("et + 1a", "=", [(1, 20), (2, None)]),
                ("et + 1a", ">=", [(1, 20)]),
                (f"cast({base + 6} as timestamp)", "=", [(1, 20), (2, 20)]),
            ):
                left = f"(select ts, {expression} as et, v from projected_l)"
                sql = f"select q.v, r.v from {source.format(left=left)}"
                tdSql.query(f"{sql} on q.et {operator} r.et order by q.v")
                assert list(tdSql.queryResult) == expected
                tdSql.error(f"{sql} on q.et {operator} r.et and q.ts = r.ts",
                            expectedErrno=0x0733)

        tdSql.execute("create stable tag_ts (ts timestamp, v int) "
                      "tags (et timestamp)")
        tdSql.execute(f"create table tagged using tag_ts tags ({base + 5})")
        tdSql.execute(f"insert into tagged values ({base + 1}, 30)")
        sql = ("select a.v, c.v from (projected_l a join projected_l b "
               "on a.ts = b.ts) left asof join tagged c ")
        tdSql.query(sql + "on a.ts >= c.ts and b.et = c.et order by a.v")
        assert list(tdSql.queryResult) == [(1, 30), (2, None)]
        tdSql.error(sql + "on a.ts >= c.et", expectedErrno=0x0733)

    def test_asof_projected_time_keys(self):
        """Use projected timestamps as ASOF time keys

        1. Check computed and constant timestamp columns on both sides.
        2. Reject a second time comparison alongside a projected timestamp.
        3. Keep timestamp tags as grouping keys with nested inputs.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci
        """
        self.do_asof_projected_time_keys()

    def do_asof_timetruncate_time_column(self):
        self._prepare_tcol_data()
        base = 1704067200000
        for table in ("trunc_l", "trunc_r"):
            tdSql.execute(
                f"create table {table} (ts timestamp, et timestamp, v int)"
            )
        tdSql.execute(f"insert into trunc_l values "
                      f"({base + 10000}, {base + 100}, 1) "
                      f"({base + 11000}, NULL, 2) "
                      f"({base + 12000}, {base + 2100}, 3)")
        tdSql.execute(f"insert into trunc_r values ({base}, {base + 1700}, 20) "
                      f"({base + 4000}, {base + 900}, 10) "
                      f"({base + 6000}, {base + 3100}, 30)")
        left_time = "timetruncate(l.et, 1s)"
        right_time = "timetruncate(r.et, 1s)"
        for source in ("trunc_l l left asof join trunc_r r",
                       "trunc_r r right asof join trunc_l l"):
            sql = f"select l.v, r.v from {source} on "
            for condition, expected in (
                (f"{left_time} = {right_time}",
                 [(1, 10), (2, None), (3, None)]),
                (f"{right_time} <= {left_time}", [(1, 10), (3, 20)]),
                (f"{left_time} = r.ts", [(1, 20), (2, None), (3, None)]),
            ):
                tdSql.query(sql + condition + " order by l.v")
                assert list(tdSql.queryResult) == expected
            tdSql.error(sql + f"{left_time} = {right_time} and l.ts = r.ts",
                        expectedErrno=0x0733)

    def test_asof_timetruncate_time_column(self):
        """Use TIMETRUNCATE on ordinary ASOF time columns

        1. Check equality, inequalities, and a mixed primary time comparison.
        2. Verify unmatched rows and reject a second time comparison.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci
        """
        self.do_asof_timetruncate_time_column()

    def do_asof_timetruncate_calendar_timezone(self):
        tdSql.prepare(dbname="asof_trunc_calendar", vgroups=1)
        for table in ("trunc_l", "trunc_r"):
            tdSql.execute(f"create table {table} "
                          "(ts timestamp, et timestamp, v int)")
        tdSql.execute("insert into trunc_l values "
                      "('2026-08-15T12:40:00Z', '2026-08-15T12:45:00Z', 1) "
                      "('2026-08-15T12:41:00Z', NULL, 2)")
        tdSql.execute("insert into trunc_r values "
                      "('2026-08-16T00:00:00Z', '2026-08-01T00:00:00Z', 10) "
                      "('2026-08-16T00:00:01Z', '2026-07-01T00:00:00Z', 20) "
                      "('2026-08-16T00:00:02Z', '2026-01-01T00:00:00Z', 30) "
                      "('2026-08-16T00:00:03Z', '2026-08-15T12:30:00Z', 40) "
                      "('2026-08-16T00:00:04Z', '2026-08-15T12:00:00Z', 50)")

        for unit, timezone, match in (
            ("1n", "UTC", 10), ("1q", "UTC", 20), ("1y", "UTC", 30),
            ("1h", "+0530", 40),
        ):
            expr = f"timetruncate(et, {unit}, '{timezone}')"
            for source in ("{left} l left asof join trunc_r r",
                           "trunc_r r right asof join {left} l"):
                direct = source.format(left="trunc_l")
                projected = source.format(
                    left=f"(select {expr} as et, v from trunc_l)"
                )
                for operator, expected in (
                    ("=", [(1, match), (2, None)]),
                    (">=", [(1, match)]),
                ):
                    tdSql.query(f"select l.v, r.v from {projected} "
                                f"on l.et {operator} r.et order by l.v")
                    assert list(tdSql.queryResult) == expected
                    tdSql.query(f"select l.v, r.v from {direct} on "
                                f"timetruncate(l.et, {unit}, '{timezone}') "
                                f"{operator} r.et order by l.v")
                    assert list(tdSql.queryResult) == expected, tdSql.sql

    def test_asof_timetruncate_calendar_timezone(self):
        """Match calendar and timezone truncation to scalar ASOF projections

        Verify month, quarter, year and half-hour offset truncation on
        ordinary time columns for equality and directional matches.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci
        """
        self.do_asof_timetruncate_calendar_timezone()

    def do_asof_cross_precision_timetruncate(self):
        base = 1704067200000
        for precision, scale in (("ms", 1), ("us", 1000), ("ns", 1000000)):
            db = f"asof_trunc_{precision}"
            tdSql.prepare(dbname=db, precision=precision, vgroups=1)
            tdSql.execute(f"create table {db}.t "
                          "(ts timestamp, et timestamp, v int)")
            if precision == "ms":
                tdSql.execute(f"insert into {db}.t values "
                              f"({base}, {base + 250}, 1) "
                              f"({base + 1}, NULL, 2)")
            else:
                ts = base * scale
                tdSql.execute(f"insert into {db}.t values ({ts}, {ts}, 10) "
                              f"({ts + 1}, {ts + 100 * scale}, 20)")

        for db in ("asof_trunc_us", "asof_trunc_ns"):
            for source in (f"asof_trunc_ms.t l left asof join {db}.t r",
                           f"{db}.t r right asof join asof_trunc_ms.t l"):
                sql = f"select l.v, r.v from {source} on "
                for condition, expected in (
                    ("timetruncate(l.et, 1s) >= r.et", [(1, 10)]),
                    ("r.et <= timetruncate(l.et, 1s)", [(1, 10)]),
                    ("timetruncate(l.et, 1s) = r.et", [(1, 10), (2, None)]),
                    ("timetruncate(l.et, 1s) >= timetruncate(r.et, 1s) "
                     "jlimit 2", [(1, 10), (1, 20)]),
                    ("timetruncate(l.et, 1h, '+0530') >= "
                     "timetruncate(r.et, 1h, '+0530') jlimit 2",
                     [(1, 10), (1, 20)]),
                ):
                    tdSql.query(sql + condition + " order by l.v, r.v")
                    assert list(tdSql.queryResult) == expected, condition

            for source in (f"{db}.t r left asof join asof_trunc_ms.t l",
                           f"asof_trunc_ms.t l right asof join {db}.t r"):
                sql = f"select r.v, l.v from {source} on "
                for operator, expected in (
                    (">=", [(10, 1), (20, 1)]),
                    ("=", [(10, 1), (20, None)]),
                ):
                    tdSql.query(sql + f"r.et {operator} timetruncate(l.et, 1s) "
                                "order by r.v")
                    assert list(tdSql.queryResult) == expected, sql

        tdSql.execute("create stable asof_trunc_ms.s "
                      "(ts timestamp, et timestamp, v int) "
                      "tags (tag_ts timestamp)")
        tdSql.execute("create table asof_trunc_ms.tagged "
                      f"using asof_trunc_ms.s tags ({base})")
        for condition in (
            "l.tag_ts >= r.et",
            "r.et <= timetruncate(l.tag_ts, 1s)",
            "timetruncate(l.et + 1s, 1s) = r.et",
        ):
            tdSql.error("select l.v, r.v from asof_trunc_ms.tagged l "
                        "left asof join asof_trunc_us.t r on " + condition,
                        expectedErrno=0x0733)

    def test_asof_cross_precision_timetruncate(self):
        """Compare truncated ASOF keys across database precisions

        Check ms/us and ms/ns joins with truncation on either or both inputs.
        Reject invalid time operands at the same stage as equal-precision joins.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci
        """
        self.do_asof_cross_precision_timetruncate()

    def test_B4_timetruncate_tcol_supported(self):
        """JOIN ON timetruncate(a.t_col) = timetruncate(b.t_col) is supported

        Truncate ordinary timestamp columns to hours and verify four matching join rows.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from ct1 a join ct2 b "
            "on timetruncate(a.t_col,1h) = timetruncate(b.t_col,1h) "
            "order by a.ts, a.val, b.val;"
        )
        tdSql.checkRows(4)

    # ══════════════════════════════════════════════════════════════════════════
    # C. Table-to-table: t_col as secondary condition (ts is primary)
    # ══════════════════════════════════════════════════════════════════════════

    def test_C1_ts_primary_tcol_equal_secondary(self):
        """JOIN ON a.ts = b.ts AND a.t_col = b.t_col — ts primary, t_col filters

        Combine primary-timestamp equality with ordinary timestamp equality and verify two matches.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from ct1 a join ct2 b "
            "on a.ts = b.ts and a.t_col = b.t_col;"
        )
        # ts matches at 00:00/01:00/02:00; t_col match: 00:00(10=10)✓ 01:00(11=11)✓ 02:00(12≠13)✗
        tdSql.checkRows(2)

    def test_C2_ts_primary_tcol_gt_secondary(self):
        """JOIN ON a.ts = b.ts AND a.t_col > b.t_col — inequality secondary condition

        Combine primary-timestamp equality with an ordinary timestamp inequality and verify no matches.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from ct1 a join ct2 b "
            "on a.ts = b.ts and a.t_col > b.t_col;"
        )
        # 00:00(10>10?no) 01:00(11>11?no) 02:00(12>13?no) => 0 rows
        tdSql.checkRows(0)

    # ══════════════════════════════════════════════════════════════════════════
    # D. WINDOW JOIN with t_col as ON condition (works for table-to-table)
    # ══════════════════════════════════════════════════════════════════════════

    def test_D1_window_join_on_tcol(self):
        """LEFT WINDOW JOIN ON a.t_col = b.t_col — accepted, t_col match

        Apply ordinary timestamp equality inside a one-hour window and verify four rows.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.t_col, a.val, b.ts, b.t_col, b.val "
            "from ct1 a left window join ct2 b "
            "on a.t_col = b.t_col window_offset(-1h, 1h);"
        )
        tdSql.checkRows(4)

    def test_D2_window_join_on_tcol_wider_offset(self):
        """LEFT WINDOW JOIN ON t_col with wider offset

        Expand the window to two hours while retaining the ordinary-column filter and four rows.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.t_col, a.val, b.ts, b.t_col, b.val "
            "from ct1 a left window join ct2 b "
            "on a.t_col = b.t_col window_offset(-2h, 2h);"
        )
        tdSql.checkRows(4)

    def test_D3_window_join_on_tcol_zero_offset(self):
        """LEFT WINDOW JOIN ON t_col with zero offset (exact match)

        Use a zero-width window with ordinary timestamp equality and verify four rows.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.t_col, a.val, b.ts, b.t_col, b.val "
            "from ct1 a left window join ct2 b "
            "on a.t_col = b.t_col window_offset(0h, 0h);"
        )
        tdSql.checkRows(4)

    def test_D4_window_join_on_tcol_with_null(self):
        """LEFT WINDOW JOIN ON t_col when t_col has NULL values

        Include a NULL ordinary timestamp and verify that the left window join preserves both left rows.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.execute("create table ct3 using stb tags(3);")
        tdSql.execute(
            "insert into ct3 values "
            "('2024-01-01 00:00:00', NULL, 100) "
            "('2024-01-01 01:00:00', '2024-01-01 10:00:00', 200);"
        )
        tdSql.query(
            "select a.ts, a.t_col, a.val, b.val "
            "from ct3 a left window join ct2 b "
            "on a.t_col = b.t_col window_offset(-1h, 1h);"
        )
        tdSql.checkRows(2)

    def test_D5_window_join_on_ts_with_on_rejected(self):
        """LEFT WINDOW JOIN ON a.ts = b.ts — rejected (ts ON condition not allowed)

        Verify that WINDOW JOIN rejects explicit primary-timestamp equality in its ON clause.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.error(
            "select a.ts, a.val, b.val from ct1 a left window join ct2 b "
            "on a.ts = b.ts window_offset(-1h, 1h);"
        )

    def test_D6_window_join_on_timetruncate_tcol_rejected(self):
        """LEFT WINDOW JOIN ON timetruncate(t_col) — rejected

        Verify that WINDOW JOIN rejects TIMETRUNCATE expressions in its ON clause.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.error(
            "select a.ts, a.val, b.val from ct1 a left window join ct2 b "
            "on timetruncate(a.t_col,1h) = timetruncate(b.t_col,1h) "
            "window_offset(-1h, 1h);"
        )

    # ══════════════════════════════════════════════════════════════════════════
    # E. Subquery JOIN timelines
    # ══════════════════════════════════════════════════════════════════════════

    def test_E1_subquery_no_ts_join_on_tcol_supported(self):
        """Subquery without ts, JOIN ON t_col — supported

        Join subqueries projecting only ordinary timestamps and values and verify four matches.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.t_col, a.val, b.val "
            "from (select t_col, val from ct1) a "
            "join (select t_col, val from ct2) b "
            "on a.t_col = b.t_col;"
        )
        tdSql.checkRows(4)

    def test_E2_subquery_no_ts_timetruncate_tcol_supported(self):
        """Subquery without ts supports JOIN ON timetruncate(t_col)

        Join hour-truncated ordinary timestamps without projecting the primary timestamp and verify four matches.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.t_col, a.val, b.val "
            "from (select t_col, val from ct1) a "
            "join (select t_col, val from ct2) b "
            "on timetruncate(a.t_col,1h) = timetruncate(b.t_col,1h) "
            "order by a.t_col, a.val, b.val;"
        )
        tdSql.checkRows(4)

    def test_E3_subquery_with_ts_join_on_tcol_supported(self):
        """Subquery with ts in projection, but JOIN ON t_col — supported

        Project primary timestamps but join on ordinary timestamps and verify four matches.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.t_col, a.val, b.val "
            "from (select ts, t_col, val from ct1) a "
            "join (select ts, t_col, val from ct2) b "
            "on a.t_col = b.t_col;"
        )
        tdSql.checkRows(4)

    def test_E4_mixed_subquery_table_on_tcol_supported(self):
        """One side subquery (no ts), other side table, ON t_col — supported

        Join a subquery without a primary timestamp to a child table and verify four matches.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.t_col, a.val, b.val "
            "from (select t_col, val from ct1) a "
            "join ct2 b on a.t_col = b.t_col;"
        )
        tdSql.checkRows(4)

    def test_E5_subquery_window_join_on_ordered_tcol(self):
        """Subquery WINDOW JOIN ignores NULL preserved-side effective time

        Verify that NULL effective times are excluded from ordered subqueries.

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
            - 2026-09-04 Tony Zhang Updated temporal JOIN subquery coverage
        """
        self._prepare_tcol_data()
        tdSql.execute(
            "insert into ct1 values "
            "('2024-01-01 05:00:00', NULL, 5);"
        )
        tdSql.query(
            "select a.t_col, a.val, b.val "
            "from (select t_col, val from ct1 order by t_col) a "
            "left window join "
            "(select t_col, val from ct2 order by t_col) b "
            "window_offset(0h, 0h);"
        )
        tdSql.checkRows(4)
        for row in range(tdSql.queryRows):
            assert tdSql.getData(row, 0) is not None

    def test_E6_subquery_order_alias_conflict(self):
        """Temporal JOIN sorts the selected time despite an alias conflict

        Verify that an alias conflict does not change the selected join time.

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-09-04 Tony Zhang Added temporal JOIN ordering coverage
            - 2026-09-22 Expect the primary column despite an alias conflict
        """
        self._prepare_tcol_data()
        for peer in ("ct2 b", "(ct2 b join ct2 p on b.ts = p.ts)"):
            tdSql.query(
                "select a.val, b.val from "
                "(select t_col as ts, ts as primary_ts, val "
                f"from ct1 order by ct1.ts) a left asof join {peer} "
                "order by a.val;"
            )
            tdSql.checkRows(4)
            for row, expected in enumerate((10, 20, 30, 30)):
                tdSql.checkData(row, 0, row + 1)
                tdSql.checkData(row, 1, expected)

    # ══════════════════════════════════════════════════════════════════════════
    # F. Supertable join with t_col
    # ══════════════════════════════════════════════════════════════════════════

    def test_F1_supertable_join_on_ts(self):
        """Baseline: supertable INNER JOIN ON ts with tag filter

        Filter supertable inputs by tag and verify three primary-timestamp matches.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from stb a join stb b "
            "on a.ts = b.ts and a.g = 1 and b.g = 2;"
        )
        tdSql.checkRows(3)

    def test_F2_supertable_join_on_tcol_supported(self):
        """Supertable JOIN ON t_col — supported

        Filter supertable inputs by tag and verify four ordinary-timestamp matches.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from stb a join stb b "
            "on a.t_col = b.t_col and a.g = 1 and b.g = 2;"
        )
        tdSql.checkRows(4)

    # ══════════════════════════════════════════════════════════════════════════
    # G. Fallback timeline verification (confirms timeline works without join)
    # ══════════════════════════════════════════════════════════════════════════

    def test_G1_fallback_timeline_first_last(self):
        """Subquery without ts: first()/last() work via fallback timeline

        Query first and last values from a subquery without ts and verify the fallback timeline endpoints.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select first(val), last(val) from (select t_col, val from ct1);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 3)

    def test_G2_fallback_timeline_order_by(self):
        """Subquery without ts: ORDER BY t_col works

        Sort a subquery without ts by its ordinary timestamp column and verify four result rows.

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select t_col, val from (select t_col, val from ct1) order by t_col;"
        )
        tdSql.checkRows(4)

    def test_G3_tcol_stable_results_ans(self):
        """Stable t_col JOIN and fallback timeline results are covered by ans file

        Compare ordinary-timestamp join and fallback timeline results with the expected answer file.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-09 Added stable result-file coverage
        """
        self._prepare_tcol_data()
        sql_file = etool.curFile(__file__, "in/test_join_ts_sort_tcol_results.in")
        ans_file = etool.curFile(__file__, "ans/test_join_ts_sort_tcol_results.ans")
        tdCom.compare_testcase_result(sql_file, ans_file, "test_join_ts_sort_tcol_results")

    # ══════════════════════════════════════════════════════════════════════════
    # H. Mixed conditions edge cases
    # ══════════════════════════════════════════════════════════════════════════

    def test_H1_ts_plus_timetruncate_tcol_supported(self):
        """JOIN ON a.ts = b.ts AND timetruncate(a.t_col,1d) = timetruncate(b.t_col,1d)

        — primary timestamp key plus secondary timestamp residual condition

        Since: v3.4.1.0

        Labels: common,ci

        Jira: None

        History:
            - 2025-06-29 Created for join time-column coverage
        """
        self._prepare_tcol_data()
        tdSql.query(
            "select a.ts, a.val, b.val from ct1 a join ct2 b "
            "on a.ts = b.ts and "
            "timetruncate(a.t_col,1d) = timetruncate(b.t_col,1d);"
        )
        tdSql.checkRows(3)

    # ══════════════════════════════════════════════════════════════════════════
    # Group 1: TIMETRUNCATE tz mismatch (FS 场景1)
    # ══════════════════════════════════════════════════════════════════════════

    def test_1_1_baseline_order_by_ts(self):
        """TC-1.1 Baseline: ORDER BY ts, result N1 used as reference for Group 1

        Establish a positive join-count baseline using subqueries ordered by their primary timestamps.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d, 1) = timetruncate(b.ts, 1d, 1);"
        )
        tdSql.checkRows(1)
        assert tdSql.getData(0, 0) > 0, "Baseline N1 must be > 0"

    def test_1_2_order_by_tt_tz0_join_on_tz1(self):
        """TC-1.2 ORDER BY TIMETRUNCATE(ts,1d,0) + JOIN ON tz=1 — correct result

        Compare timezone-0 truncation ordering with raw timestamp ordering when the join uses timezone 1.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d, 1) = timetruncate(b.ts, 1d, 1);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by timetruncate(ts, 1d, 0)) a "
            "join "
            "(select ts, val from stb1 order by timetruncate(ts, 1d, 0)) b "
            "on timetruncate(a.ts, 1d, 1) = timetruncate(b.ts, 1d, 1);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

    def test_1_3_order_by_tt_tz1_join_on_tz0(self):
        """TC-1.3 ORDER BY TIMETRUNCATE(ts,1d,1) + JOIN ON tz=0 — correct result

        Compare timezone-1 truncation ordering with an unordered baseline when the join uses timezone 0.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1) a "
            "join "
            "(select ts, val from stb1) b "
            "on timetruncate(a.ts, 1d, 0) = timetruncate(b.ts, 1d, 0);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by timetruncate(ts, 1d, 1)) a "
            "join "
            "(select ts, val from stb1 order by timetruncate(ts, 1d, 1)) b "
            "on timetruncate(a.ts, 1d, 0) = timetruncate(b.ts, 1d, 0);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

    # ══════════════════════════════════════════════════════════════════════════
    # Group 2: ON condition two-sides tz different (FS 场景2)
    # ══════════════════════════════════════════════════════════════════════════

    def test_2_1_cross_tz_on_condition(self):
        """TC-2.1 ON TIMETRUNCATE(a.ts,1d,0) = TIMETRUNCATE(b.ts,1d,1) — correct result

        Execute a join whose two TIMETRUNCATE keys use different timezone flags and verify one aggregate row.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        expected_count = self._daily_join_count(0, 1)
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by timetruncate(ts, 1d, 0)) a "
            "join "
            "(select ts, val from stb1 order by timetruncate(ts, 1d, 1)) b "
            "on timetruncate(a.ts, 1d, 0) = timetruncate(b.ts, 1d, 1);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expected_count)

    # ══════════════════════════════════════════════════════════════════════════
    # Group 3: Granularity mismatch (FS 场景3)
    # ══════════════════════════════════════════════════════════════════════════

    def test_3_1_order_by_1w_join_on_1d(self):
        """TC-3.1 ORDER BY TIMETRUNCATE(ts,1w) + JOIN ON 1d — correct result

        Compare weekly input ordering with raw timestamp ordering for joins on daily timestamp buckets.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by timetruncate(ts, 1w)) a "
            "join "
            "(select ts, val from stb1 order by timetruncate(ts, 1w)) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

    def test_3_2_order_by_1h_join_on_1d(self):
        """TC-3.2 ORDER BY TIMETRUNCATE(ts,1h) + JOIN ON 1d — 1h < 1d, naturally correct

        Compare hourly input ordering with raw timestamp ordering for joins on daily timestamp buckets.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by timetruncate(ts, 1h)) a "
            "join "
            "(select ts, val from stb1 order by timetruncate(ts, 1h)) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

    # ══════════════════════════════════════════════════════════════════════════
    # Group 4: ts scalar expression ORDER BY (FS 场景4)
    # ══════════════════════════════════════════════════════════════════════════

    def test_4_1_order_by_ts_plus_1(self):
        """TC-4.1 ORDER BY ts + 1 — correct (was accidentally correct before)

        Compare input ordering by ts + 1 with raw timestamp ordering and verify equal join counts.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts + 1) a "
            "join "
            "(select ts, val from stb1 order by ts + 1) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

    def test_4_2_order_by_cast_ts_bigint(self):
        """TC-4.2 ORDER BY CAST(ts AS BIGINT) — no longer rejected after optimization

        Compare input ordering by CAST(ts AS BIGINT) with raw timestamp ordering and verify equal join counts.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by cast(ts as bigint)) a "
            "join "
            "(select ts, val from stb1 order by cast(ts as bigint)) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

    def test_4_3_order_by_ts_mul_1(self):
        """TC-4.3 ORDER BY ts * 1 — no longer rejected after optimization

        Compare input ordering by ts * 1 with raw timestamp ordering and verify equal join counts.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts * 1) a "
            "join "
            "(select ts, val from stb1 order by ts * 1) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

    # ══════════════════════════════════════════════════════════════════════════
    # Group 5: Non-ts column ORDER BY (FS 场景5)
    # ══════════════════════════════════════════════════════════════════════════

    def test_5_1_order_by_val(self):
        """TC-5.1 ORDER BY val — no longer rejected after optimization

        Compare ascending value ordering on both inputs with timestamp ordering and verify equal join counts.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by val) a "
            "join "
            "(select ts, val from stb1 order by val) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

    def test_5_2_order_by_val_desc(self):
        """TC-5.2 ORDER BY val DESC — no longer rejected

        Compare descending value ordering on both inputs with timestamp ordering and verify equal join counts.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by val desc) a "
            "join "
            "(select ts, val from stb1 order by val desc) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

    def test_5_3_mixed_one_side_val_other_ts(self):
        """TC-5.3 Mixed: one side ORDER BY val, other ORDER BY ts

        Order one input by value and the other by timestamp and compare the count with the timestamp baseline.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by val) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

    def test_5_4_mixed_val_desc_and_ts(self):
        """TC-5.4 Mixed: one side ORDER BY val DESC, other ORDER BY ts

        Mix descending value ordering and timestamp ordering and compare the count with the timestamp baseline.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by val desc) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

        tdSql.query(
            "select a.ts, b.ts from "
            "(select ts, val from stb1 order by val desc) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
            "order by a.ts;"
        )
        self._check_asc_order(0)

    # ══════════════════════════════════════════════════════════════════════════
    # Group 6: Sort direction (FS §4.4)
    # ══════════════════════════════════════════════════════════════════════════

    def test_6_1_outer_order_by_desc_limit(self):
        """TC-6.1 Outer ORDER BY ts DESC LIMIT — result rows in DESC order

        Apply descending timestamp ordering and LIMIT 5 after the join and check row count and ordering.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select a.ts, b.ts from "
            "(select ts, val from stb1 order by timetruncate(ts, 1d, 0)) a "
            "join "
            "(select ts, val from stb1 order by timetruncate(ts, 1d, 0)) b "
            "on timetruncate(a.ts, 1d, 1) = timetruncate(b.ts, 1d, 1) "
            "order by a.ts desc "
            "limit 5;"
        )
        tdSql.checkRows(5)
        self._check_desc_order(0)

    def test_6_2_outer_no_order_limit(self):
        """TC-6.2 No outer ORDER BY + LIMIT 10 — returns detail rows without error

        Apply LIMIT 10 without outer ordering and verify that the join returns at most ten rows.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select a.ts, b.ts from "
            "(select ts, val from stb1 order by val) a "
            "join "
            "(select ts, val from stb1 order by val) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
            "limit 10;"
        )
        assert tdSql.queryRows <= 10

    def test_6_3_outer_order_desc_overrides_child_val_order(self):
        """TC-6.3 Outer ORDER BY DESC drives both JOIN input sort directions

        Order inputs by value, then verify that outer timestamp ordering returns five descending rows.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-09 Added for parent inputTsOrder priority
        """
        self._prepare_sort_data()
        tdSql.query(
            "select a.ts, b.ts from "
            "(select ts, val from stb1 order by val) a "
            "join "
            "(select ts, val from stb1 order by val) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
            "order by a.ts desc "
            "limit 5;"
        )
        tdSql.checkRows(5)
        self._check_desc_order(0)

    def test_6_3_1_inner_desc_limit_outer_order_limit(self):
        """TC-6.3.1 Inner DESC LIMIT is preserved before outer ORDER BY LIMIT

        Limit descending subquery inputs before the join and verify the endpoints selected by outer ordering.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-15 Added for opposite inner/outer sort direction with LIMIT
        """
        self._prepare_sort_data()
        tdSql.query("select count(*) from t1;")
        tdSql.checkData(0, 0, 5)
        tdSql.query("select count(*) from t2;")
        tdSql.checkData(0, 0, 5)

        # t1 DESC LIMIT 2 must keep the last two t1 rows before JOIN.
        # The outer ORDER BY only chooses opposite endpoints from that limited set.
        tdSql.query(
            "select a.ts, b.ts from "
            "(select ts, val from t1 order by ts desc limit 2) a "
            "join "
            "(select ts, val from t2 order by ts desc limit 2) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
            "order by a.ts asc "
            "limit 1;"
        )
        tdSql.checkRows(1)
        asc_ts = tdSql.getData(0, 0)
        tdSql.checkData(0, 0, "2024-01-01 18:00:00")

        tdSql.query(
            "select a.ts, b.ts from "
            "(select ts, val from t1 order by ts desc limit 2) a "
            "join "
            "(select ts, val from t2 order by ts desc limit 2) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
            "order by a.ts desc "
            "limit 1;"
        )
        tdSql.checkRows(1)
        desc_ts = tdSql.getData(0, 0)
        tdSql.checkData(0, 0, "2024-01-02 00:00:00")

        assert asc_ts < desc_ts, (
            f"Outer ORDER BY LIMIT did not select opposite endpoints: "
            f"asc_ts={asc_ts}, desc_ts={desc_ts}"
        )

    def test_6_4_explain_join_sort_uses_raw_ts(self):
        """TC-6.4 EXPLAIN result for JOIN input sort is covered by ans file

        Compare EXPLAIN output for join input sorting with the expected plan answer file.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-09 Added for DS EXPLAIN coverage
        """
        self._prepare_sort_data()
        sql_file = etool.curFile(__file__, "in/test_join_ts_sort_explain.in")
        ans_file = etool.curFile(__file__, "ans/test_join_ts_sort_explain.ans")
        tdCom.compare_testcase_result(
            sql_file, ans_file, "test_join_ts_sort_explain",
            result_transform=tdCom.normalize_windows_shanghai_explain,
        )

    def test_6_5_stable_sort_results_ans(self):
        """Stable TIMETRUNCATE JOIN sort results are covered by ans file

        Compare TIMETRUNCATE join sorting results with the expected answer file.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-09 Added stable result-file coverage
        """
        self._prepare_sort_data()
        sql_file = etool.curFile(__file__, "in/test_join_ts_sort_results.in")
        ans_file = etool.curFile(__file__, "ans/test_join_ts_sort_results.ans")
        tdCom.compare_testcase_result(sql_file, ans_file, "test_join_ts_sort_results")

    def test_7_1_asof_subquery_input(self):
        """TC-7.1 ASOF JOIN accepts ordered subquery inputs

        Check LEFT and RIGHT ASOF JOIN results with ordered subqueries.

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-09 Converted from merged_all.in reject case
            - 2026-09-04 Tony Zhang Updated temporal JOIN subquery coverage
        """
        self._prepare_sort_data()
        self._check_col(
            "select a.ts, a.val, b.val from "
            "(select ts, val from t1 order by ts) a "
            "left asof join "
            "(select ts, val from t2 order by ts) b "
            "order by a.ts;",
            2,
            (None, 10, 20, 30, 40),
        )
        self._check_col(
            "select l.ts, l.val, r.val from t1 l left asof join "
            "(select ts, val from t2 order by ts desc) r "
            "order by l.ts;",
            2,
            (None, 10, 20, 30, 40),
        )
        self._check_col(
            "select a.val, b.val from "
            "(select ts, val from t1 order by ts) a "
            "right asof join "
            "(select ts, val from t2 order by ts) b "
            "order by b.ts;",
            0,
            (1, 2, 3, 4, 5),
        )

    def test_8_1_window_subquery_input(self):
        """TC-8.1 WINDOW JOIN accepts ordered subquery inputs

        Check LEFT and RIGHT WINDOW JOIN results with ordered subqueries.

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-09 Converted from merged_all.in reject case
            - 2026-09-04 Tony Zhang Updated temporal JOIN subquery coverage
        """
        self._prepare_sort_data()
        self._check_col(
            "select a.ts, a.val, b.val from "
            "(select ts, val from t1 order by ts) a "
            "left window join "
            "(select ts, val from t2 order by ts) b "
            "window_offset(-2h, 4h) order by a.ts;",
            2,
            (10, 20, 30, 40, None),
        )
        self._check_col(
            "select a.val, b.val from "
            "(select ts, val from t1 order by ts) a "
            "right window join "
            "(select ts, val from t2 order by ts) b "
            "window_offset(0h, 0h) order by b.ts;",
            0,
            (None,) * 5,
        )

    def test_8_2_virtual_table_temporal_join_input(self):
        """ASOF/WINDOW JOIN accepts virtual-table inputs.

        Check virtual tables on either side with table and subquery inputs.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-09-07 Tony Zhang Added virtual-table JOIN coverage
        """
        self._prepare_sort_data()
        tdSql.execute(
            "create vtable v_t1("
            "ts timestamp, val int from t1.val);"
        )
        tdSql.execute(
            "create vtable v_t2("
            "ts timestamp, val int from t2.val);"
        )

        self._check_col(
            "select v.ts, v.val, r.val from v_t1 v "
            "left asof join t2 r order by v.ts;",
            2,
            (None, 10, 20, 30, 40),
        )
        self._check_col(
            "select l.val, v.val from t1 l "
            "right asof join v_t2 v order by v.ts;",
            0,
            (1, 2, 3, 4, 5),
        )
        self._check_col(
            "select v.ts, v.val, r.val from v_t1 v left window join "
            "(select ts, val from t2 order by ts) r "
            "window_offset(-2h, 4h) order by v.ts;",
            2,
            (10, 20, 30, 40, None),
        )
        self._check_col(
            "select l.val, v.val from "
            "(select ts, val from t1 order by ts) l "
            "right window join v_t2 v "
            "window_offset(0h, 0h) order by v.ts;",
            0,
            (None,) * 5,
        )

    def test_8_3_window_time_columns(self):
        """WINDOW_TIME selects ordered timestamp columns for WINDOW JOIN.

        Check explicit timestamp columns from tables and virtual tables.

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-09-07 Tony Zhang Added WINDOW_TIME column coverage
        """
        self._prepare_sort_data()
        self._check_col(
            "select l.ts, l.val, r.val from t1 l left window join t2 r "
            "window_time(l.ts, r.ts) window_offset(-2h, 4h) "
            "order by l.ts;",
            2,
            (10, 20, 30, 40, None),
        )

        tdSql.execute(
            "create vtable v_t1("
            "ts timestamp, val int from t1.val);"
        )
        self._check_col(
            "select v.ts, v.val, r.val from v_t1 v "
            "left window join t2 r window_time(v.ts, r.ts) "
            "window_offset(-2h, 4h) order by v.ts;",
            2,
            (10, 20, 30, 40, None),
        )

        self._prepare_tcol_data()
        self._check_col(
            "select l.val, r.val from "
            "(select ts source_ts, t_col event_ts, val from ct1 "
            "order by event_ts) l left window join "
            "(select ts source_ts, t_col event_ts, val from ct2 "
            "order by event_ts) r window_time(l.event_ts, r.event_ts) "
            "window_offset(0h, 0h) order by l.event_ts, l.val;",
            1,
            (10, 10, 20, 40),
        )

        tdSql.error(
            "select * from ct1 l left window join ct2 r "
            "window_time(r.ts, r.ts) window_offset(-1h, 1h);"
        )
        tdSql.error(
            "select * from ct1 l left window join ct2 r "
            "window_time(l.missing, r.ts) window_offset(-1h, 1h);"
        )
        tdSql.error(
            "select * from ct1 l left window join ct2 r "
            "window_time(l.val, r.ts) window_offset(-1h, 1h);"
        )
        tdSql.error(
            "select * from ct1 l left window join ct2 r "
            "window_time(1, r.ts) window_offset(-1h, 1h);"
        )
        tdSql.query(
            "select * from ct1 l left window join ct2 r "
            "window_time(now(), r.ts) window_offset(-1h, 1h) jlimit 1;"
        )
        tdSql.checkRows(4)
        tdSql.error(
            "select * from ct1 l left asof join ct2 r "
            "window_time(l.ts, r.ts);"
        )

    # ══════════════════════════════════════════════════════════════════════════
    # Temporal JOIN automatic input ordering
    # ══════════════════════════════════════════════════════════════════════════

    def do_temporal_direction_matrix(self):
        self._prepare_sort_data()
        orders = ("ts", "ts desc", "val desc")
        for side in ("left", "right"):
            for kind in ("asof", "window"):
                suffix = "window_offset(-2h, 4h)" if kind == "window" else ""
                join = f"{side} {kind} join"
                tail = f"{suffix} order by l.ts, r.ts"
                tdSql.query(
                    f"select l.val, r.val from t1 l {join} t2 r {tail}"
                )
                expected = list(tdSql.queryResult)
                for left in orders:
                    for right in orders:
                        tdSql.query(
                            "select l.val, r.val from "
                            f"(select ts, val from t1 order by {left}) l "
                            f"{join} "
                            f"(select ts, val from t2 order by {right}) r "
                            f"{tail}"
                        )
                        tdSql.checkRows(len(expected))
                        for row, values in enumerate(expected):
                            for col, value in enumerate(values):
                                tdSql.checkData(row, col, value)
        print("temporal direction matrix ................ [ passed ]")

    def do_temporal_limit_boundaries(self):
        self._prepare_sort_data()
        for order in ("val desc", "ts desc"):
            self._check_col(
                "select l.val, r.val from "
                f"(select ts, val from t1 order by {order} "
                "limit 2 offset 1) l left window join "
                "(select ts, val from t2 order by ts) r "
                "window_offset(-2h, 4h) jlimit 1 order by l.ts desc;",
                1, (40, 30),
            )
        self._check_col(
            "select l.val, r.val from t1 l left window join "
            "(select ts, val from t2 order by ts desc limit 2) r "
            "window_offset(-2h, 4h) order by l.ts;",
            1, (None, None, None, 40, None),
        )
        self._check_col(
            "select l.val, r.val from t1 l left asof join "
            "(select ts, val from t2 where val < 0 order by val) r "
            "order by l.ts;", 1, (None,) * 5,
        )
        print("temporal limit boundaries ................ [ passed ]")

    def do_temporal_nonprimary_time(self):
        self._prepare_tcol_data()
        tdSql.execute(
            "insert into ct1 values ('2024-01-01 05:00:00', null, 5)"
        )
        tdSql.execute(
            "insert into ct2 values ('2024-01-01 05:00:00', null, 50)"
        )
        tdSql.execute(
            "create vtable v_ct1(ts timestamp, "
            "t_col timestamp from ct1.t_col, val int from ct1.val)"
        )
        for left in ("ct1", "v_ct1"):
            self._check_col(
                f"select l.val, r.val from {left} l left window join ct2 r "
                "window_time(l.t_col, r.t_col) window_offset(0h, 0h) "
                "order by l.val;", 1, (10, 20, 40, 10),
            )
        self._check_col(
            "select l.val, r.val from ct1 l right window join ct2 r "
            "window_time(l.t_col, r.t_col) window_offset(0h, 0h) "
            "order by r.val, l.val;", 0, (1, 4, 2, None, 3),
        )
        self._check_col(
            "select l.val, r.val from "
            "(select ts, t_col, val from ct1 order by t_col desc) l "
            "left window join ct2 r window_time(l.t_col, r.t_col) "
            "window_offset(0h, 0h) order by l.val;",
            1, (10, 20, 40, 10),
        )
        print("temporal nonprimary time ................. [ passed ]")

    def do_temporal_null_time(self):
        self._prepare_tcol_data()
        tdSql.execute(
            "create table temporal_null_l "
            "(ts timestamp, effective_ts timestamp, val int)"
        )
        tdSql.execute(
            "create table temporal_null_r "
            "(ts timestamp, effective_ts timestamp, val int)"
        )
        tdSql.execute(
            "insert into temporal_null_l values "
            "('2024-01-01 00:00:00', '2024-01-01 10:00:00', 1) "
            "('2024-01-01 01:00:00', NULL, 2) "
            "('2024-01-01 02:00:00', '2024-01-01 12:00:00', 3)"
        )
        tdSql.execute(
            "insert into temporal_null_r values "
            "('2024-01-01 00:00:00', '2024-01-01 10:00:00', 10) "
            "('2024-01-01 01:00:00', NULL, 20) "
            "('2024-01-01 02:00:00', '2024-01-01 12:00:00', 30)"
        )

        left = "(select effective_ts, val from temporal_null_l)"
        right = "(select effective_ts, val from temporal_null_r)"
        expected = [(1, 10), (3, 30)]
        for side in ("left", "right"):
            driver = "l" if side == "left" else "r"
            for kind in ("asof", "window"):
                if kind == "asof":
                    op = ">=" if side == "left" else "<="
                    explicit = f"on l.effective_ts {op} r.effective_ts"
                    suffix = ""
                else:
                    explicit = (
                        "window_time(l.effective_ts, r.effective_ts)"
                    )
                    suffix = "window_offset(0s, 0s)"
                for time_clause in ("", explicit):
                    sql = (
                        f"select l.val, r.val from {left} l "
                        f"{side} {kind} join {right} r "
                        f"{time_clause} {suffix} order by {driver}.val"
                    )
                    tdSql.query(sql)
                    assert list(tdSql.queryResult) == expected, sql
        print("temporal NULL time ....................... [ passed ]")

    def do_temporal_global_order(self):
        self._prepare_tcol_data()
        for child, start in (("ct1", 0), ("ct2", 1)):
            for batch in range(5):
                values = " ".join(
                    f"({1704153600000 + (i * 2 + start) * 1000}, "
                    f"{1704153600000 + (9999 - i * 2 - start) * 1000}, "
                    f"{i * 2 + start})"
                    for i in range(batch * 1000, (batch + 1) * 1000)
                )
                tdSql.execute(f"insert into {child} values {values}")
        tdSql.query(
            "select l.val, r.val from "
            "(select ts, val from stb where ts >= 1704153600000 "
            "order by val desc) l left window join "
            "(select ts, val from stb where ts >= 1704153600000) r "
            "window_offset(0s, 0s) order by l.ts"
        )
        tdSql.checkRows(10000)
        for row in range(10000):
            tdSql.checkData(row, 0, row)
            tdSql.checkData(row, 1, row)
        print("temporal global order .................... [ passed ]")

    def _check_temporal_sort_count(self, sql, expected):
        tdSql.query("explain " + sql)
        count = sum(
            "Sort input_order=" in str(tdSql.getData(row, 0))
            for row in range(tdSql.queryRows)
        )
        assert count == expected, (sql, count, expected)

    def do_temporal_redundant_sort(self):
        self._prepare_sort_data()
        expected = [(value, value) for value in range(1, 6)]
        for join in ("left asof", "right asof",
                     "left window", "right window"):
            suffix = " window_offset(0s, 0s) jlimit 1" \
                if "window" in join else ""
            for side in (0, 1):
                for limit, sorts in (("", 1), (" limit 100", 2)):
                    child = (
                        "(select ts time_alias, val from t1 "
                        f"where val > 0 order by val desc{limit})"
                    )
                    left, right = (child, "t1") if side == 0 \
                        else ("t1", child)
                    sql = (
                        f"select l.val, r.val from {left} l "
                        f"{join} join {right} r{suffix}"
                    )
                    tdSql.query(sql)
                    actual = sorted(
                        (tdSql.getData(row, 0), tdSql.getData(row, 1))
                        for row in range(tdSql.queryRows)
                    )
                    assert actual == expected, (sql, actual)
                    self._check_temporal_sort_count(sql, sorts)

        sql = (
            "select l.val, r.val from "
            "(select ts, val from t1 order by val desc "
            "limit 2 offset 1) l left window join t1 r "
            "window_offset(0s, 0s) jlimit 1"
        )
        tdSql.query(sql)
        tdSql.checkRows(2)
        for row, value in enumerate((3, 4)):
            tdSql.checkData(row, 0, value)
            tdSql.checkData(row, 1, value)
        self._check_temporal_sort_count(sql, 2)
        print("temporal redundant input sort ............ [ passed ]")

    def do_temporal_duplicate_sort_boundary(self):
        self._prepare_tcol_data()
        tdSql.execute(
            "create table pk_rows "
            "(ts timestamp, id int primary key, val int)"
        )
        tdSql.execute(
            "insert into pk_rows values "
            "('2024-01-01 00:00:00', 1, 1) "
            "('2024-01-01 00:00:00', 2, 4)"
        )
        for source, key, sorts in (("ct1", "t_col", 3),
                                   ("pk_rows", "ts", 2)):
            candidates = {10: {1, 4}, 20: {None}, 30: {None}, 40: {None}}
            if source == "ct1":
                candidates.update({20: {2}, 40: {3}})
            expected = sorted(
                (left, right)
                for left, values in candidates.items() for right in values
            )
            for order in ("val desc", "ts desc, val"):
                for limit in ("", " limit 100"):
                    sql = (
                        "select l.val, r.val from ct2 l left window join "
                        f"(select {key}, val from {source} "
                        f"order by {order}{limit}) r "
                        f"window_time(l.{key}, r.{key}) "
                        "window_offset(0s, 0s)"
                    )
                    tdSql.query(sql)
                    tdSql.checkRows(len(expected))
                    actual = sorted(
                        (tdSql.getData(row, 0), tdSql.getData(row, 1))
                        for row in range(tdSql.queryRows)
                    )
                    assert actual == expected, (sql, actual, expected)
                    expected_sorts = sorts if limit else sorts - 1
                    if key == "ts" and order == "ts desc, val":
                        # The primary-time order also serves the join.
                        expected_sorts = 1
                    self._check_temporal_sort_count(sql, expected_sorts)
                    tdSql.query(sql + " jlimit 1")
                    tdSql.checkRows(len(candidates))
                    left_values = []
                    for row in range(tdSql.queryRows):
                        left = tdSql.getData(row, 0)
                        right = tdSql.getData(row, 1)
                        left_values.append(left)
                        assert right in candidates[left], (sql, left, right)
                    assert sorted(left_values) == sorted(candidates), sql
        print("temporal duplicate sort boundary ......... [ passed ]")

    def test_8_4_temporal_input_alignment(self):
        """Correct temporal JOIN input order without changing input rows

        1. Check all directions for LEFT/RIGHT ASOF and WINDOW JOIN.
        2. Preserve LIMIT, OFFSET, JLIMIT and outer ordering.
        3. Check NULL default ASOF and explicit/implicit WINDOW time keys.
        4. Cover non-primary time, virtual tables and duplicate timestamps.
        5. Check global ordering across child tables and data blocks.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-09-07 Tony Zhang Added temporal input ordering tests
        """
        self.do_temporal_direction_matrix()
        self.do_temporal_limit_boundaries()
        self.do_temporal_nonprimary_time()
        self.do_temporal_null_time()
        self.do_temporal_global_order()

    def test_8_5_temporal_redundant_sort(self):
        """Remove only unobservable temporal input sorting

        1. Compare results and Sort counts with a nonbinding LIMIT control.
        2. Cover both sides of LEFT/RIGHT ASOF and WINDOW JOIN.
        3. Preserve LIMIT/OFFSET and duplicate-time JLIMIT behavior,
           including composite-primary-key inputs.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-09-07 Tony Zhang Added temporal redundant-sort tests
            - 2026-09-08 Tony Zhang Added nonunique time and original sort tests
        """
        self.do_temporal_redundant_sort()
        self.do_temporal_duplicate_sort_boundary()

    def test_8_6_asof_explicit_time(self):
        """Resolve explicit ASOF time before sorting or filtering inputs.

        Check explicit time keys across input directions, sorts, and filters.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-09-08 Tony Zhang Covered explicit time selection
        """
        self._prepare_tcol_data()
        base = 1704067200000
        left_rows = [(1, 1), (3, 2), (5, 3), (7, 4)]
        right_rows = [(0, 10), (3, 20), (4, 30), (6, 40)]
        for table, rows in (("asof_l", left_rows), ("asof_r", right_rows)):
            tdSql.execute(
                f"create table {table} "
                "(ts timestamp, other_ts timestamp, val int)"
            )
            for (time, val), other in zip(rows, (9, None, 1, 3)):
                other_sql = "NULL" if other is None else str(base + other)
                tdSql.execute(
                    f"insert into {table} values "
                    f"({base + time}, {other_sql}, {val})"
                )

        comparisons = {
            ">": lambda left, right: left > right,
            ">=": lambda left, right: left >= right,
            "=": lambda left, right: left == right,
            "<": lambda left, right: left < right,
            "<=": lambda left, right: left <= right,
        }
        reverse = {">": "<", ">=": "<=", "=": "=", "<": ">",
                   "<=": ">="}
        variants = (
            ("", left_rows, "", right_rows),
            ("order by other_ts desc", left_rows,
             "order by ts desc", right_rows),
            ("order by val desc limit 2 offset 1", left_rows[1:3],
             "order by other_ts", right_rows),
            ("order by ts desc", left_rows,
             "order by ts desc limit 2 offset 1", right_rows[1:3]),
            ("where val < 0", [], "", right_rows),
            ("", left_rows, "where val < 0", []),
        )
        for side in ("left", "right"):
            for op, compare in comparisons.items():
                for lorder, lrows, rorder, rrows in variants:
                    expected = []
                    probes = lrows if side == "left" else rrows
                    for time, val in probes:
                        if side == "left":
                            candidates = [row for row in rrows
                                          if compare(time, row[0])]
                        else:
                            candidates = [row for row in lrows
                                          if compare(row[0], time)]
                        match = min(candidates, key=lambda row: abs(
                            row[0] - time))[1] if candidates else None
                        expected.append((val, match) if side == "left"
                                        else (match, val))
                    for swapped in (False, True):
                        condition = f"l.time_key {op} r.time_key"
                        if swapped:
                            condition = (
                                f"r.time_key {reverse[op]} l.time_key"
                            )
                        sql = (
                            "select l.val, r.val from "
                            "(select other_ts, ts time_key, val "
                            f"from asof_l {lorder}) l {side} asof join "
                            "(select other_ts, ts time_key, val "
                            f"from asof_r {rorder}) r on {condition} "
                            f"order by {'l' if side == 'left' else 'r'}.val"
                        )
                        tdSql.query(sql)
                        assert list(tdSql.queryResult) == expected, sql

        for condition in (
            "l.time_key >= r.time_key",
            "timetruncate(l.time_key, 1a) >= "
            "timetruncate(r.time_key, 1a)",
        ):
            sql = (
                "select l.val, r.val from "
                "(select other_ts, time_key, val from "
                "(select other_ts, ts time_key, val from asof_l "
                "order by other_ts desc) s) l left asof join "
                "(select other_ts, ts time_key, val from asof_r) r "
                f"on {condition} order by l.val"
            )
            tdSql.query(sql)
            assert list(tdSql.queryResult) == [(1, 10), (2, 20),
                                               (3, 30), (4, 40)], sql

        for condition in (
            "l.ts >= r.ts and l.val >= r.val",
            "l.ts >= r.ts and l.ts <= r.ts",
        ):
            tdSql.error(
                "select l.val, r.val from asof_l l left asof join "
                f"asof_r r on {condition}"
            )
        tdSql.query(
            "select l.val, r.val from asof_l l left asof join "
            "asof_r r on l.ts >= r.ts and l.val = r.val order by l.val"
        )
        assert list(tdSql.queryResult) == [(val, None) for _, val in left_rows]

    def do_virtual_stable_window_time(self):
        tdSql.execute("create table window_values (ts timestamp, val int)")
        tdSql.execute("create table window_events (ts timestamp, event_ts timestamp)")
        tdSql.execute(
            "insert into window_values values (1704067200000, 3) (1704067202000, 4) "
            "window_events values "
            "(1704067200000, 1704067201000) (1704067202000, 1704067201000)"
        )
        tdSql.execute(
            "create stable virtual_window (ts timestamp, val int, event_ts timestamp) "
            "tags (g int) virtual 1"
        )
        tdSql.execute(
            "create vtable v_window (val from window_values.val, "
            "event_ts from window_events.event_ts) using virtual_window tags (1)"
        )
        tdSql.query(
            "select v.val, r.val from virtual_window v left window join tag_r r "
            "window_time(v.event_ts, r.ts) window_offset(0s, 0s) order by v.val"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 3)
        tdSql.checkData(0, 1, 2)
        tdSql.checkData(1, 0, 4)
        tdSql.checkData(1, 1, 2)
        print("Virtual stable WINDOW_TIME with a secondary timestamp [passed]")

    def test_8_7_temporal_tag_inputs(self):
        """Preserve tag sources and grouped non-primary temporal inputs.

        Check tag sources and non-primary time columns on both join sides.
        Keep separate virtual rows with the same explicit WINDOW_TIME value.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-09-08 Tony Zhang Covered corrective sorts and tag sources
            - 2026-12-16 Peng Rongkun Covered an explicit virtual stable WINDOW_TIME
        """
        self._prepare_tcol_data()
        baseline = [
            (1, 1), (1, 4), (2, 2), (3, 3), (4, 1), (4, 4),
            (10, 10), (20, 20), (30, 30), (40, 40),
        ]
        reordered = [
            (1, 3), (2, 2), (3, 3), (4, 1), (4, 4),
            (10, 10), (20, 20), (30, 30), (40, 40),
        ]
        for side in ("left", "right"):
            for keys, expected in (
                ("l.t_col, r.t_col", baseline),
                ("l.t_col + 1h, r.t_col + 1h", baseline),
                (
                    "case when l.val = 1 then l.t_col + 2h "
                    "else l.t_col end, r.t_col",
                    reordered,
                ),
            ):
                sql = (
                    "select /*+ NO_BATCH_SCAN() */ l.val, r.val "
                    f"from stb l {side} window join stb r "
                    "on l.g = r.g "
                    f"window_time({keys}) window_offset(0h, 0h) "
                    "order by l.val, r.val"
                )
                tdSql.query(sql)
                assert list(tdSql.queryResult) == expected, sql
        tdSql.execute(
            "create stable tag_source(ts timestamp, val int) "
            "tags(event_ts timestamp, g int)"
        )
        for name, ts, value in (("tag_l", 1704067200000, 1),
                                ("tag_r", 1704067201000, 2)):
            tdSql.execute(
                f"create table {name} using tag_source tags({ts}, 1)"
            )
            tdSql.execute(f"insert into {name} values({ts}, {value})")
        for side in ("left", "right"):
            for keys in ("l.event_ts, r.event_ts", "l.ts, r.event_ts",
                         "l.event_ts, r.ts"):
                sql = (
                    "select /*+ NO_BATCH_SCAN() */ l.val, r.val "
                    f"from tag_source l {side} window join tag_source r "
                    "on l.g = r.g "
                    f"window_time({keys}) window_offset(0s, 0s) "
                    "order by l.val"
                )
                tdSql.query(sql)
                assert list(tdSql.queryResult) == [(1, 1), (2, 2)], sql

        tdSql.execute(
            "create stable virtual_tags(ts timestamp, val int) "
            "tags(event_ts timestamp) virtual 1"
        )
        tdSql.execute(
            "create vtable v_tag_l(val from tag_l.val) "
            "using virtual_tags tags(event_ts from tag_r.event_ts)"
        )
        for source in ("v_tag_l", "virtual_tags"):
            for side in ("left", "right"):
                sql = (
                    f"select v.val, r.val from {source} v "
                    f"{side} window join tag_r r "
                    "window_time(v.event_ts, r.ts) window_offset(0s, 0s)"
                )
                tdSql.query(sql)
                assert list(tdSql.queryResult) == [(1, 2)], sql
            for side in ("left", "right"):
                for explicit in (False, True):
                    condition = "v.event_ts = r.event_ts"
                    if explicit:
                        condition = "v.ts >= r.ts and " + condition
                    sql = (
                        f"select v.val, r.val from {source} v "
                        f"{side} asof join tag_r r on {condition}"
                    )
                    expected = [(1, None)] if side == "left" else \
                        ([(None, 2)] if explicit else [(1, 2)])
                    for _ in range(10):
                        tdSql.query(sql)
                        assert list(tdSql.queryResult) == expected, sql
            for clause in ("order by event_ts", "partition by event_ts",
                           "where event_ts is not null"):
                tdSql.query(f"select val from {source} {clause}")
                assert list(tdSql.queryResult) == [(1,)], clause
            tdSql.query(
                f"select count(*) from {source} group by event_ts "
                "having event_ts is not null"
            )
            assert list(tdSql.queryResult) == [(1,)]

        self.do_virtual_stable_window_time()

    def test_8_8_temporal_primary_time_priority(self):
        """Prefer projected primary time over earlier timestamp columns

        Check constants, star expansion, aliases and nested projections.
        Preserve selection when either peer contains a JOIN.
        Keep explicit WINDOW_TIME selection ahead of the default time key.

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-09-21 Tony Zhang Added primary time selection tests
            - 2026-09-22 Cover mixed nested temporal JOIN inputs
        """
        self._prepare_tcol_data()
        inputs = (
            "select now() anchor, * from {table}",
            "select t_col, ts time_key, val from {table} "
            "order by t_col desc",
            "select anchor, time_key, val from "
            "(select now() anchor, ts time_key, val from {table}) s "
            "order by val desc",
            "select cast('2024-01-01 10:00:00' as timestamp) anchor, "
            "ts, val from {table}",
        )
        expected = {
            ("left", "asof"): (10, 20, 30, 30),
            ("right", "asof"): (1, 2, 3, 4),
            ("left", "window"): (10, 20, 30, None),
            ("right", "window"): (1, 2, 3, None),
        }
        for source in inputs:
            left = source.format(table="ct1")
            right = source.format(table="ct2")
            for side, driver, col in (("left", "l", 1), ("right", "r", 0)):
                for kind, suffix in (
                    ("asof", ""), ("window", "window_offset(0s, 0s)")
                ):
                    for left_input, right_input in (
                        (f"({left}) l", f"({right}) r"),
                        (f"({left}) l",
                         "(ct2 r join ct2 p on r.ts = p.ts)"),
                        ("(ct1 l join ct1 p on l.ts = p.ts)",
                         f"({right}) r"),
                    ):
                        self._check_col(
                            f"select l.val, r.val from {left_input} "
                            f"{side} {kind} join {right_input} {suffix} "
                            f"order by {driver}.val",
                            col, expected[(side, kind)],
                        )
        for side, col, order, values in (
            ("left", 1, "l.val, r.val", (10, 20, 40, 10)),
            ("right", 0, "r.val, l.val", (1, 4, 2, None, 3)),
        ):
            self._check_col(
                "select l.val, r.val from (select now() anchor, * "
                f"from ct1) l {side} window join "
                "(select now() anchor, * from ct2) r "
                "window_time(l.t_col, r.t_col) window_offset(0s, 0s) "
                f"order by {order}", col, values,
            )

    def test_8_9_temporal_constant_time_fallback(self):
        """Allow the first timestamp to be constant without a primary column

        Check NOW and literal timestamps before ordinary timestamp columns.

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-09-21 Tony Zhang Added constant time fallback tests
        """
        self._prepare_tcol_data()
        for time_expr in ("now()", "cast('2024-01-01' as timestamp)"):
            # Filter the non-driving side to one row; every driving row then
            # matches it, so the peer column repeats that row's value.
            for side, driver, col, lfilt, rfilt, val in (
                ("left", "l", 1, "", " where val = 20", 20),
                ("right", "r", 0, " where val = 2", "", 2),
            ):
                left = f"select {time_expr} anchor, t_col, val from ct1{lfilt}"
                right = f"select {time_expr} anchor, t_col, val from ct2{rfilt}"
                for kind, suffix in (
                    ("asof", ""), ("window", "window_offset(0s, 0s)")
                ):
                    self._check_col(
                        f"select l.val, r.val from ({left}) l "
                        f"{side} {kind} join ({right}) r {suffix} "
                        f"order by {driver}.val",
                        col, (val,) * 4,
                    )

    def test_8_10_window_time_expressions(self):
        """Use timestamp expressions as each side's window reference.

        Verify WINDOW_TIME expression matching, window offsets, JLIMIT,
        and rejection of unsupported expressions.

        Since: v3.4.3.0

        Labels: common,ci

        History:
            - 2026-09-30 Tony Zhang Added WINDOW_TIME expression coverage
        """
        self._prepare_sort_data()
        common = "from t1 l {side} window join t2 r window_time({keys}) "
        same = (
            "timestamp '2024-01-01 00:00:00', "
            "timestamp '2024-01-01 00:00:00'"
        )
        later = (
            "timestamp '2024-01-01 00:00:00', "
            "timestamp '2024-01-01 01:00:00'"
        )
        for side in ("left", "right"):
            tdSql.query(
                "select l.val, r.val "
                + common.format(side=side, keys=same)
                + "window_offset(0s, 0s)"
            )
            tdSql.checkRows(25)
            tdSql.query(
                "select l.val, r.val "
                + common.format(side=side, keys=same)
                + "window_offset(0s, 0s) jlimit 2"
            )
            tdSql.checkRows(10)

        self._check_col(
            "select l.val, r.val "
            + common.format(side="left", keys=later)
            + "window_offset(0s, 2h) order by l.val, r.val",
            1,
            tuple(v for _ in range(5) for v in (10, 20, 30, 40, 50)),
        )
        self._check_col(
            "select l.val, r.val "
            + common.format(side="right", keys=later)
            + "window_offset(0s, 2h) order by r.val",
            0,
            (None,) * 5,
        )

        for side, order, col, expected in (
            ("left", "l.val", 1, (10, 20, 30, 40, None)),
            ("right", "r.val", 0, (1, 2, 3, 4, None)),
        ):
            self._check_col(
                "select l.val, r.val "
                + common.format(
                    side=side,
                    keys="timetruncate(l.ts + 3h, 1h), r.ts",
                )
                + f"window_offset(0s, 0s) order by {order}",
                col,
                expected,
            )

        disorder = (
            "l.ts + case when l.val = 1 then 9h else -3h end, r.ts"
        )
        self._check_col(
            "select l.val, r.val "
            + common.format(side="left", keys=disorder)
            + "window_offset(0s, 0s) order by l.val",
            1,
            (20, 10, 20, 30, 40),
        )
        self._check_col(
            "select l.val, r.val "
            + common.format(side="left", keys=disorder)
            + "window_offset(0h, 6h) jlimit 1 order by l.val",
            1,
            (20, 10, 20, 30, 40),
        )

        tdSql.execute(
            "create vtable v_expr("
            "ts timestamp, val int from t1.val)"
        )
        self._check_col(
            "select v.val, r.val from v_expr v left window join t2 r "
            "window_time(v.ts + 3h, r.ts) "
            "window_offset(0s, 0s) order by v.val",
            1,
            (10, 20, 30, 40, None),
        )
        self._check_col(
            "select l.val, r.val from "
            "(select ts, val from t1 order by val desc) l "
            "left window join t2 r "
            "window_time(l.ts + 3h, r.ts) "
            "window_offset(0s, 0s) order by l.val",
            1,
            (10, 20, 30, 40, None),
        )

        self._check_col(
            "select l.val, count(r.val) from t1 l "
            "left window join t2 r "
            "window_time(l.ts + 3h, r.ts) "
            "window_offset(0s, 0s) order by l.val",
            1,
            (1, 1, 1, 1, 0),
        )
        self._check_col(
            "select l.val, count(r.val) from t1 l "
            "left window join t2 r "
            "window_time(l.ts + 3h, r.ts) "
            "window_offset(0s, 0s) "
            "having count(r.val) > 0 order by l.val",
            0,
            (1, 2, 3, 4),
        )

        self._check_col(
            "select l.val, r.val "
            + common.format(
                side="left",
                keys="case when l.val = 1 then "
                "cast(null as timestamp) else l.ts + 3h end, r.ts",
            )
            + "window_offset(0s, 0s) order by l.val",
            1,
            (20, 30, 40, None),
        )

        self._check_col(
            "select a.val, r.val from "
            "(t1 a join t1 b on a.ts = b.ts) "
            "left window join t2 r "
            "window_time(coalesce(a.ts + 3h, b.ts), r.ts) "
            "window_offset(0s, 0s) order by a.val",
            1,
            (10, 20, 30, 40, None),
        )

        self._check_col(
            "select l.val, r.val from t1 l right window join t2 r "
            "window_time(l.ts, case when r.val = 10 then "
            "cast(null as timestamp) else r.ts - 3h end) "
            "window_offset(0s, 0s) order by r.val",
            1,
            (20, 30, 40, 50),
        )
        self._check_col(
            "select l.val, r.val from t1 l right window join t2 r "
            "window_time(l.ts, case when r.val = 10 then "
            "cast(null as timestamp) else r.ts - 3h end) "
            "window_offset(0s, 0s) order by r.val",
            0,
            (2, 3, 4, None),
        )
        self._check_col(
            "select a.val, r.val from "
            "(t1 a join t1 b on a.ts = b.ts) "
            "left window join t2 r "
            "window_time(a.ts, r.ts - 3h) "
            "window_offset(0s, 0s) order by a.val",
            1,
            (10, 20, 30, 40, None),
        )

        tdSql.query(
            "select l.val, r.val "
            + common.format(
                side="left",
                keys="cast(null as timestamp), r.ts",
            )
            + "window_offset(0s, 0s)"
        )
        tdSql.checkRows(0)

        tdSql.query(
            "select l.val, r.val "
            + common.format(
                side="left",
                keys="cast('2024-01-01 00:00:00' as timestamp), "
                "cast('2024-01-01 00:00:00' as timestamp)",
            )
            + "window_offset(0s, 0s)"
        )
        tdSql.checkRows(25)

        tdSql.error(
            "select * "
            + common.format(side="left", keys="'2024-01-01', r.ts")
            + "window_offset(0s, 0s)",
            expectedErrno=0x2666,
        )
        tdSql.error(
            "select * "
            + common.format(
                side="left",
                keys="cast(rand() as timestamp), r.ts",
            )
            + "window_offset(0s, 0s)",
            expectedErrno=0x264F,
        )
        tdSql.error(
            "select * from t1 l left window join t2 r "
            "window_time(l.ts + (select max(ts) from t2), r.ts) "
            "window_offset(0s, 0s)",
            expectedErrno=0x2666,
            expectErrInfo="WINDOW_TIME requires a row expression",
            fullMatched=False,
        )

    def _prepare_window_us_data(self):
        tdSql.execute(f"drop database if exists {DB_EXPR_US}")
        tdSql.execute(f"create database {DB_EXPR_US} precision 'us'")
        tdSql.execute(f"use {DB_EXPR_US}")
        tdSql.execute("create table l (ts timestamp, val int)")
        tdSql.execute("create table r (ts timestamp, val int)")
        tdSql.execute(
            "insert into l values ('2024-01-01 00:00:00.000001', 1)"
        )
        tdSql.execute(
            "insert into r values ('2024-01-01 00:00:00.000002', 2)"
        )

    def test_8_11_window_offset_us_precision(self):
        """Interpret microsecond offsets in the input database precision.

        Verify that a one-microsecond WINDOW_OFFSET includes the matching
        right row when both inputs use microsecond timestamp precision.

        Since: v3.4.3.0

        Labels: common,ci

        History:
            - 2026-09-30 Tony Zhang Covered microsecond WINDOW_OFFSET
        """
        self._prepare_window_us_data()
        try:
            self._check_col(
                "select l.val, r.val from l left window join r "
                "window_time(l.ts, r.ts) window_offset(0u, 1u)",
                1,
                (2,),
            )
        finally:
            tdSql.execute(f"drop database {DB_EXPR_US}")

    def test_8_12_window_time_us_expressions(self):
        """Evaluate window time expressions in microsecond precision.

        Check constant and arithmetic WINDOW_TIME expressions against the
        expected row with one-microsecond and zero-offset windows.

        Since: v3.4.3.0

        Labels: common,ci

        History:
            - 2026-09-30 Tony Zhang Covered microsecond time keys
        """
        self._prepare_window_us_data()
        try:
            for keys, offset in (
                (
                    "timestamp '2024-01-01 00:00:00.000001', r.ts",
                    "window_offset(0u, 1u)",
                ),
                ("l.ts + 1u, r.ts", "window_offset(0u, 0u)"),
            ):
                self._check_col(
                    "select l.val, r.val from l left window join r "
                    f"window_time({keys}) {offset}",
                    1,
                    (2,),
                )
        finally:
            tdSql.execute(f"drop database {DB_EXPR_US}")

    def do_window_cross_precision(self):
        ms_db = "window_join_precision_ms"
        us_db = "window_join_precision_us"
        ns_db = "window_join_precision_ns"
        databases = ((ms_db, "ms"), (us_db, "us"), (ns_db, "ns"))
        try:
            for db, precision in databases:
                tdSql.execute(f"drop database if exists {db}")
                block_options = (
                    " duration 1d minrows 10 maxrows 200 stt_trigger 1"
                    if db == us_db else ""
                )
                tdSql.execute(
                    f"create database {db} precision '{precision}' "
                    f"vgroups 1 keep 36500{block_options}"
                )
                tdSql.execute(f"create table {db}.t (ts timestamp, v int)")
            tdSql.execute(
                f"insert into {ms_db}.t values (1767225600123, 1) "
                "(1767225600126, 2)"
            )
            tdSql.execute(
                f"insert into {us_db}.t values (1767225600123455, 1) "
                "(1767225600123456, 1) (1767225600123457, 1) "
                "(1767225600123458, 1) (1767225600126456, 9)"
            )
            tdSql.execute(
                f"insert into {ns_db}.t values (1767225600123456001, 1) "
                "(1767225600123456002, 1)"
            )

            left = f"{ms_db}.t a"
            right = f"{us_db}.t b"
            select = "select cast(a.ts as bigint), cast(b.ts as bigint) from "
            expected = [
                (1767225600123, 1767225600123456),
                (1767225600123, 1767225600123457),
                (1767225600126, None),
            ]
            for join, keys in (
                (f"{left} left window join {right} on a.v = b.v", "a.ts, b.ts"),
                (
                    f"{right} right window join {left} on a.v = b.v",
                    "b.ts, a.ts",
                ),
            ):
                tdSql.checkResultsByArray(
                    select + join + f" window_time({keys}) "
                    "window_offset(457u, 456u) order by a.ts, b.ts",
                    expected,
                    retry=1,
                )
                tdSql.checkResultsByArray(
                    select + join + " window_offset(0s, 0s) order by a.ts",
                    [(1767225600123, None), (1767225600126, None)],
                    retry=1,
                )

            tdSql.checkResultsByArray(
                select + f"{left} left window join {right} on a.v = b.v "
                "window_time(a.ts + 1a, b.ts) window_offset(-544u, -543u) "
                "order by a.ts, b.ts",
                expected,
                retry=1,
            )
            nested = (
                f"({left} join {ms_db}.t c on a.ts = c.ts) "
                f"left window join {right} on a.v = b.v"
            )
            tdSql.checkResultsByArray(
                select + nested + " window_offset(456u, 457u) "
                "order by a.ts, b.ts",
                expected,
                retry=1,
            )
            for unit in ("n", "q", "y"):
                tdSql.error(
                    select + nested + f" window_offset(0s, 1{unit}) limit 0",
                    expectedErrno=0x2673,
                )
            overflow = (
                select + f"({left} join {ms_db}.t c on a.ts = c.ts) "
                f"left window join {ms_db}.t b "
                "window_offset(0s, 9223372036854775807s)"
            )
            for limit in ("", " limit 0", " jlimit 0"):
                tdSql.error(overflow + limit, expectedErrno=0x2605)
            other = (
                "select cast(ts as bigint), cast(v as bigint) "
                f"from {ms_db}.t where v = 1"
            )
            for db in (ns_db, ms_db):
                sql = (
                    select + f"(select a.ts from {db}.t a join {db}.t c "
                    f"on a.ts = c.ts) a left window join {ms_db}.t b "
                    "window_offset(0s, 10000000000s)"
                )
                for limit in ("", " limit 0", " jlimit 0"):
                    if db == ns_db:
                        tdSql.error(sql + limit, expectedErrno=0x2605)
                    else:
                        tdSql.query(sql + limit)
                        tdSql.checkRows(0 if limit else 3)
                union = f"({sql} union all {other} limit 0) union all {other}"
                if db == ns_db:
                    tdSql.error(union, expectedErrno=0x2605)
                else:
                    tdSql.checkResultsByArray(
                        union,
                        [(1767225600123, 1)],
                        retry=1,
                    )
                    tdSql.query(f"{sql} union all ({other} limit 0)")
                    tdSql.checkRows(3)
            for limit in ("", " limit 0"):
                tdSql.error(
                    select + nested + " window_offset(0s, 1b)" + limit,
                    expectedErrno=0x2673,
                )
            tdSql.error(
                f"select (select a.v from {nested} "
                f"window_offset(0s, 1b) limit 0) from {ms_db}.t",
                expectedErrno=0x2673,
            )
            tdSql.checkResultsByArray(
                select + f"{right} right window join {ns_db}.t a "
                "on a.v = b.v window_offset(-1b, -1b) order by a.ts",
                [(1767225600123456001, 1767225600123456),
                 (1767225600123456002, None)],
                retry=1,
            )
            tdSql.error(
                f"select a.v from {left} left window join {right} "
                "window_offset(0s, 1b)",
                expectedErrno=0x2673,
            )
            self.check_timestamp_projection(ms_db, us_db, ns_db)
            self.check_stream_timestamp_projection(ms_db, us_db, ns_db)
            self.check_join_timestamp_keys(ms_db, ns_db)
            self.check_window_cross_precision_bounds(ms_db, ns_db)
            self.check_window_cross_precision_desc_blocks(ms_db, us_db)
        finally:
            for db, _ in databases:
                tdSql.execute(f"drop database if exists {db}")
        print("cross-precision WINDOW JOIN .............. [ passed ]")

    def check_timestamp_projection(self, ms_db, us_db, ns_db):
        from ctypes import POINTER, c_int64, c_void_p, cast
        from taos.cinterface import (
            taos_fetch_fields_e, taos_fetch_row_raw, taos_result_precision,
        )

        for db, precision, offset, ticks in (
            (us_db, 1, "456u", 1767225600123456),
            (ns_db, 2, "456001b", 1767225600123456001),
        ):
            join = (f"from {ms_db}.t a left window join {db}.t b "
                    f"on a.v=b.v window_offset({offset},{offset})")
            sql = f"select a.ts as ats,b.ts as bts {join} order by a.ts"
            tdSql.cursor.execute(sql)
            result = tdSql.cursor._result
            fields = taos_fetch_fields_e(result)
            assert taos_result_precision(result) == 0
            assert [f.precision for f in fields] == [0, precision]
            rows = []
            while True:
                row = taos_fetch_row_raw(result)
                if not row:
                    break
                cells = cast(row, POINTER(c_void_p))
                rows.append(tuple(c_int64.from_address(cell).value
                                  if cell else None for cell in cells[:2]))
            assert rows == [(1767225600123, ticks),
                            (1767225600126, None)]
            tdSql.checkResultsByArray(
                f"select cast(bts as bigint) from ({sql}) q order by ats",
                [(ticks,), (None,)], retry=1,
            )
            tdSql.checkResultsByArray(
                f"select cast(cast(bts as timestamp) as bigint) "
                f"from ({sql}) q order by ats",
                [(ticks,), (None,)], retry=1,
            )
            tdSql.cursor.execute(
                f"select cast(bts as timestamp) from ({sql}) q "
                "where bts is not null"
            )
            result = tdSql.cursor._result
            assert taos_result_precision(result) == 0
            assert taos_fetch_fields_e(result)[0].precision == precision
            cell = cast(taos_fetch_row_raw(result), POINTER(c_void_p))[0]
            assert c_int64.from_address(cell).value == ticks
            tdSql.cursor.execute(
                f"select min(bts),max(bts) from ({sql}) q where bts is not null"
            )
            result = tdSql.cursor._result
            fields = taos_fetch_fields_e(result)
            assert [f.precision for f in fields] == [precision, precision]
            cells = cast(taos_fetch_row_raw(result), POINTER(c_void_p))
            assert [c_int64.from_address(c).value for c in cells[:2]] == [
                ticks, ticks,
            ]
            matches = (f"from {ms_db}.t a left window join {db}.t b "
                       "on a.v=b.v window_offset(0s,1a) where b.v=1")
            branch = f"select b.ts as t {matches}"
            distinct = f"select distinct b.ts as t {matches}"
            first, last = ((1767225600123455, 1767225600123458)
                           if precision == 1 else (ticks, ticks + 1))
            fine_count = last - first + 1
            for dedup in (distinct, f"{branch} union {branch}"):
                tdSql.query(dedup, queryTimes=1)
                tdSql.checkRows(fine_count)
                tdSql.checkResultsByArray(
                    "select count(*),cast(min(t) as bigint),"
                    f"cast(max(t) as bigint) from ({dedup}) q",
                    [(fine_count, first, last)], retry=1,
                )
            fine = f"select ts from {db}.t where v=1"
            tdSql.query(f"{branch} union {fine}", queryTimes=1)
            tdSql.checkRows(fine_count)

            coarse = f"select ts from {ms_db}.t where v=1"
            nulls = f"select null from {db}.t where v=1"
            for op, null_count in (("union", 1), ("union all", fine_count)):
                for left, right in ((coarse, nulls), (nulls, coarse)):
                    tdSql.cursor.execute(f"{left} {op} {right}")
                    result = tdSql.cursor._result
                    assert taos_result_precision(result) == 0
                    assert taos_fetch_fields_e(result)[0].precision == 0
                    values = []
                    while row := taos_fetch_row_raw(result):
                        cell = cast(row, POINTER(c_void_p))[0]
                        values.append(c_int64.from_address(cell).value
                                      if cell else None)
                    assert values.count(None) == null_count
                    assert [v for v in values if v is not None] == [
                        1767225600123,
                    ]
            dest = f"{ms_db}.joined_{precision}"
            tdSql.execute(f"create table {dest}(ts timestamp,t timestamp)")
            tdSql.execute(f"insert into {dest} {sql}")
            tdSql.checkResultsByArray(
                f"select cast(t as bigint) from {dest} order by ts",
                [(ticks,), (None,)], retry=1,
            )
            # Bind the primary key by its position in the target list.
            tdSql.error(
                f"insert into {dest}(t,ts) {sql}", expectedErrno=0x0200,
            )
            tdSql.execute(
                f"create table {db}.joined (ts timestamp,t timestamp)"
            )
            tdSql.error(
                f"insert into {db}.joined {sql}", expectedErrno=0x0200,
            )
            tdSql.execute(
                f"insert into {db}.joined(t,ts) select a.ts,b.ts {join} "
                "where b.v=1"
            )
            tdSql.checkResultsByArray(
                f"select cast(ts as bigint),cast(t as bigint) from {db}.joined",
                [(ticks, 1767225600123)], retry=1,
            )
            second = 1000 ** (precision + 1)
            tdSql.checkResultsByArray(
                "select date(b.ts),weekday(b.ts),dayofweek(b.ts),week(b.ts),"
                "weekofyear(b.ts),cast(b.ts+1s as bigint),"
                f"cast(b.ts-1s as bigint) {join} where b.v=1",
                [("2026-01-01", 3, 5, 0, 1, ticks + second, ticks - second)],
                retry=1,
            )
            tdSql.checkResultsByArray(
                "select timediff(b.ts+5s,a.ts,1s),timediff(a.ts,b.ts+5s,1s),"
                "timediff(b.ts+5s,a.ts),timediff(a.ts,b.ts+5s) "
                f"{join} where b.v=1", [(5, -5, 5000, -5000)], retry=1,
            )
            tdSql.error(
                f"select timediff(b.ts,a.ts,1u) {join}", expectedErrno=0x280b
            )
            literal = ("'2026-01-01T00:00:00.123456Z'" if precision == 1
                       else "'2026-01-01T00:00:00.123456001Z'")
            tdSql.checkResultsByArray(
                f"select case {literal} when a.ts then 1 when b.ts then 2 "
                f"else 0 end,case {literal} when b.ts then 2 when a.ts then 1 "
                f"else 0 end {join} where b.v=1", [(2, 2)], retry=1,
            )
        tdSql.checkResultsByArray(
            f"select cast(timetruncate((select max(ts) from {us_db}.t),1s) "
            f"as bigint) from {ms_db}.t limit 1",
            [(1767225600000000,)], retry=1,
        )

    def check_stream_event_time(self, ms_db, us_db, ns_db, streams):
        from new_test_framework.utils.streamUtil import tdStream

        ms = 1767225600123
        us = ms * 1000
        ns = us * 1000
        for db, factor in ((ms_db, 1), (us_db, 1000)):
            tdSql.execute(f"create table {db}.samples(ts timestamp,v int)")
            values = " ".join(
                f"({(ms + i) * factor},{10 + i})" for i in range(3)
            )
            tdSql.execute(f"insert into {db}.samples values {values}")
        for db in (us_db, ns_db):
            tdSql.execute(f"create table {db}.events(ts timestamp,v int)")

        tdSql.execute(
            f"create table {us_db}.clock_b_out("
            "ws timestamp, wall timestamp, measured bigint, later bigint)"
        )
        queries = {
            "clock_b": (
                "select _twstart ws, _tlocaltime wall, "
                "cast(_tlocaltime as bigint) measured, "
                "cast(_tlocaltime+1s as bigint) later"
            ),
            "external_b": (
                "select _twstart ws, z.lo, z.hi, z.inc from "
                "(select cast(_wstart as bigint) lo, "
                "cast(_wend as bigint) hi, cast(_wstart+1s as bigint) inc, "
                f"count(*) n from {ms_db}.samples external_window("
                f"(select ts,ts+1s from {ms_db}.samples) w)) z"
            ),
            "lower_b": (
                f"select _twstart ws,_twstart+1s later,_twduration dur,"
                f"_tpre_wstart prev_t,min(v) val from {ms_db}.samples "
                "where _twstart <= ts"
            ),
            "upper_b": (
                f"select _twstart ws,_twduration dur,max(v) val "
                f"from {ms_db}.samples where ts <= _twstart"
            ),
            "closed_b": (
                f"select ts ws,v val from {ms_db}.samples "
                "where ts >= _twstart and ts <= _twend"
            ),
        }
        left = (
            "select _twstart ws,a.ts ats,b.ts bts,a.v val "
            f"from {ms_db}.samples a "
        )
        joins = {
            "exact_j": (
                left + f"join {us_db}.samples b on a.ts=b.ts "
                "where a.ts >= _twstart and b.ts < _twend"
            ),
            "window_j": (
                left + f"left window join {us_db}.samples b on a.v=b.v "
                "window_offset(0u,0u) "
                "where a.ts >= _twstart and a.ts < _twend"
            ),
        }
        for name, query in {**queries, **joins}.items():
            trigger = ns_db if name in joins else us_db
            target = ms_db if name == "closed_b" else trigger
            tdSql.execute(
                f"create stream {ms_db}.{name} count_window(2) "
                f"from {trigger}.events into {target}.{name}_out as {query}"
            )
            streams.append(name)
        for name in (*queries, *joins):
            tdStream.waitStreamStatus(ms_db, name, "Running")
        tdSql.execute(
            f"insert into {us_db}.events values "
            f"({us+100},1) ({us+900},2) ({us+1100},3) ({us+2100},4)"
        )
        tdSql.execute(
            f"insert into {ns_db}.events values ({ns+1},1) ({ns+1000001},2)"
        )
        tdSql.checkResultsByArray(
            "select cast(wall as bigint)-measured, later-measured "
            f"from {us_db}.clock_b_out order by ws",
            [(0, 1000000000), (0, 1000000000)], retry=30,
        )
        tdSql.checkResultsByArray(
            "select cast(ws as bigint),lo,hi,inc "
            f"from {us_db}.external_b_out order by ws",
            [(us+100, us+100, us+900, us+1000100),
             (us+1100, us+1100, us+2100, us+1001100)], retry=30,
        )
        tdSql.checkResultsByArray(
            "select cast(ws as bigint),cast(later as bigint),dur,"
            f"cast(prev_t as bigint),val from {us_db}.lower_b_out order by ws",
            [(us+100, us+1000100, 800, None, 11),
             (us+1100, us+1001100, 1000, us+100, 12)], retry=30,
        )
        tdSql.checkResultsByArray(
            f"select cast(ws as bigint),dur,val from {us_db}.upper_b_out "
            "order by ws", [(us+100, 800, 10), (us+1100, 1000, 11)], retry=30,
        )
        # The first window contains no millisecond key.
        tdSql.checkResultsByArray(
            f"select cast(ws as bigint),val from {ms_db}.closed_b_out",
            [(ms+2, 12)], retry=30,
        )
        for name in joins:
            tdSql.checkResultsByArray(
                "select cast(ws as bigint),cast(ats as bigint),"
                f"cast(bts as bigint),val from {ns_db}.{name}_out",
                [(ns+1, ms+1, us+1000, 11)], retry=30,
            )

    def check_stream_timestamp_projection(self, ms_db, us_db, ns_db):
        from new_test_framework.utils.streamUtil import tdStream

        tdSql.query("show snodes")
        create_snode = tdSql.getRows() == 0
        streams = []
        try:
            if create_snode:
                tdSql.execute("create snode on dnode 1")
            tdSql.execute(f"create table {ms_db}.trigger_t(ts timestamp,v int)")
            tdSql.execute(
                f"create table {us_db}.dst(ats timestamp,bts timestamp)"
            )
            calc = (
                f"select a.ts as ats,b.ts as bts from {ms_db}.t a "
                f"left window join {us_db}.t b on a.v=b.v "
                "window_offset(456u,456u) where b.v=1"
            )
            # The second branch makes both UNION columns microsecond outputs.
            union = f"{calc} union select ts,ts from {us_db}.t where v<0"
            for target, query in ((ms_db, union), (us_db, calc)):
                tdSql.error(
                    f"create stream {ms_db}.bad count_window(1) "
                    f"from {ms_db}.trigger_t into {target}.dst as {query}",
                    expectedErrno=0x4110,
                )
            for stream, target, query in (
                ("auto_dst", ms_db, calc), ("existing", us_db, union),
            ):
                tdSql.execute(
                    f"create stream {ms_db}.{stream} count_window(1) "
                    f"from {ms_db}.trigger_t into {target}.dst as {query}"
                )
                streams.append(stream)
            for stream, projection, union_op in (
                ("all_dst", "v", "union all"),
                ("subq_dst", f"(select max(v) from {us_db}.t) as v", "union"),
            ):
                tdSql.execute(
                    f"create stream {ms_db}.{stream} count_window(1) "
                    f"from {ms_db}.trigger_t into {us_db}.{stream}_out as "
                    f"select ts,{projection} from {us_db}.t "
                    f"where ts=1767225600123456 {union_op} "
                    f"select ts,v from {us_db}.t where v=9"
                )
                streams.append(stream)
            for stream, source, ratio, ticks in (
                ("cast_us", us_db, 1000, 1767225600123456),
                ("cast_ns", ns_db, 1000000, 1767225600123456001),
            ):
                tdSql.error(
                    f"create stream {ms_db}.{stream} count_window(1) "
                    f"from {ms_db}.trigger_t into {ms_db}.{stream}_out as "
                    f"select cast(ts/{ratio} as timestamp) as ats, "
                    f"cast(ts as timestamp) as bts from {source}.t "
                    f"where ts={ticks}", expectedErrno=0x4110,
                )
            for stream in streams:
                tdStream.waitStreamStatus(ms_db, stream, "Running")
            tdSql.execute(f"insert into {ms_db}.trigger_t values(now,1)")
            for db, values in (
                (ms_db, (1767225600123, 1767225600123456)),
                (us_db, (1767225600123000, 1767225600123456)),
            ):
                tdSql.checkResultsByArray(
                    f"select cast(ats as bigint),cast(bts as bigint) "
                    f"from {db}.dst", [values], retry=30,
                )
            for stream, first in (("all_dst", 1), ("subq_dst", 9)):
                tdSql.checkResultsByArray(
                    f"select cast(ts as bigint),v "
                    f"from {us_db}.{stream}_out order by ts",
                    [(1767225600123456, first), (1767225600126456, 9)],
                    retry=30,
                )
            self.check_stream_output_selection(ms_db, us_db, streams)
            self.check_stream_event_time(ms_db, us_db, ns_db, streams)
        finally:
            for stream in streams:
                tdSql.execute(f"drop stream {ms_db}.{stream}")
            if create_snode:
                tdSql.execute("drop snode on dnode 1")

    def check_stream_output_selection(self, ms_db, us_db, streams):
        import json
        from new_test_framework.utils.streamUtil import tdStream

        tdSql.execute(f"create table {us_db}.trig(ts timestamp,v int)")
        tdSql.execute(f"create table {us_db}.pre_out(ws timestamp,val int)")
        # The first four rows share the same millisecond and value.
        distinct = (
            f"select distinct ts as ws,v as val from {us_db}.t "
            "order by ws limit 1 offset 1"
        )
        plain = distinct.replace("distinct ", "")
        empty = (
            f"select _twstart as ws,v as val from {us_db}.t "
            "where v<0 limit 1"
        )
        notify = (
            "notify () on(window_close) where {} "
            f"notify_persist('{us_db}')"
        )
        true_filter = notify.format("cast(ws as bigint)>1767225600123455")
        false_filter = notify.format("val>1")
        force = "stream_options(force_output) " + notify.format("val>0")
        raw = (
            f"select _twstart ws,ts val from {ms_db}.t order by ts limit 1"
        )
        fine = (1767225600123456, 1)
        cases = (
            ("pre", us_db, distinct, "", fine),
            ("auto_us", us_db, distinct, true_filter, fine),
            ("limited", us_db, plain, false_filter, fine),
            ("forced", us_db, empty, force, (fine[0], None)),
            ("raw_ts", us_db, raw, "", (fine[0], 1767225600123)),
        )
        for name, target, query, options, _ in cases:
            tdSql.execute(
                f"create stream {ms_db}.{name} count_window(1) "
                f"from {us_db}.trig {options} into {target}.{name}_out "
                f"as {query}"
            )
            streams.append(name)
        for name, *_ in cases:
            tdStream.waitStreamStatus(ms_db, name, "Running")
        tdSql.execute(f"insert into {us_db}.trig values (1767225600123456,1)")
        for name, target, _, _, expected in cases:
            tdSql.checkResultsByArray(
                f"select cast(ws as bigint),cast(val as bigint) "
                f"from {target}.{name}_out", [expected], retry=30,
            )
        table = f"{us_db}.stream_notifications"
        tdSql.checkResultsByArray(
            f"select stream_name from {table}", [(f"{ms_db}.auto_us",)],
            retry=30,
        )
        tdSql.query(f"select msg from {table}")
        events = json.loads(tdSql.getData(0, 0))["events"]
        assert events[0]["result"]["data"] == [{"ws": fine[0], "val": 1}]

    def check_join_timestamp_keys(self, ms_db, ns_db):
        origin = 1767225600000
        for db, scale, keys in (
            (ms_db, 1, (9223372036855, -9223372036855, -1234, 5678)),
            (ns_db, 1000000, (2**63 - 1, 2**63 - 224192, -1234000000,
                              5678000001)),
        ):
            tdSql.execute(
                f"create table {db}.keys_t (ts timestamp, k timestamp, v int)"
            )
            values = " ".join(
                f"({(origin + i) * scale}, {key}, {i})"
                for i, key in enumerate(keys, 1)
            )
            tdSql.execute(f"insert into {db}.keys_t values {values}")

        for left, right in ((ms_db, ns_db), (ns_db, ms_db)):
            a, b = f"{left}.keys_t a", f"{right}.keys_t b"
            expected = [(1, None), (2, None), (3, 3), (4, None)]
            tdSql.checkResultsByArray(
                "select case when a.k=b.k then 1 else 0 end, "
                f"case a.k when b.k then 1 else 0 end from {a} join {b} "
                "on a.ts=b.ts order by a.v",
                [(0, 0), (0, 0), (1, 1), (0, 0)], retry=1,
            )
            scalar = f"(select max(b.k) from {b} where b.v=1)"
            tdSql.checkResultsByArray(
                f"select a.k={scalar},a.k>{scalar} from {a} where a.v=1",
                [(False, left == ms_db)], retry=1,
            )
            keys = f"select b.k from {b}"
            tdSql.checkResultsByArray(
                f"select a.v,(select max(b.v) from {b} where b.k=a.k) "
                f"from {a} order by a.v", expected, retry=1,
            )
            tdSql.query(
                f"select a.v from {a} join {b} on a.ts=b.ts "
                f"and a.k>all({keys}) order by a.v", queryTimes=1,
            )
            assert list(tdSql.queryResult) == ([(1,)] if left == ms_db else [])
            for condition, rows in (
                (f"in ({keys})", [(3,)]),
                (f"not in ({keys})", [(1,), (2,), (4,)]),
                (f"not in ({keys} where b.v < 0)", [(1,), (2,), (3,), (4,)]),
                (f"not in ({keys} union all "
                 f"select cast(null as timestamp) from {b})", []),
            ):
                sql = f"select a.v from {a} where a.k {condition} order by a.v"
                tdSql.query(sql, queryTimes=1)
                assert list(tdSql.queryResult) == rows, sql
            nullable = (f"select cast(null as timestamp) from {b} "
                        f"union all {keys}")
            for predicate, expected_values in (
                (f"> all ({keys})", [1] if left == ms_db else []),
                (f"< any ({keys})", [2, 3, 4] if left == ms_db else
                 [1, 2, 3, 4]),
                (f"> all ({nullable})", []),
                (f"> all ({keys} where b.v<0)", [1, 2, 3, 4]),
                (f"< any ({keys} where b.v<0)", []),
            ):
                sql = f"select a.v from {a} where a.k {predicate} order by a.v"
                tdSql.query(sql, queryTimes=1)
                assert [row[0] for row in tdSql.queryResult] == expected_values
            scale = 1 if left == ms_db else 1000000
            tdSql.checkResultsByArray(
                f"select a.v,b.v from {a} left asof join {b} on a.ts>=b.ts "
                f"where a.ts<={(origin + 2) * scale} order by a.v",
                [(1, 1), (2, 2)], retry=1,
            )
            for direction in ("left", "right"):
                for join, suffix in (("window", "window_offset(0s, 0s)"),
                                     ("asof", "")):
                    probe, build = ("a", "b") if direction == "left" else (
                        "b", "a"
                    )
                    sql = (
                        f"select {probe}.v, {build}.v from {a} {direction} "
                        f"{join} join {b} on a.k = b.k {suffix} "
                        f"order by {probe}.v"
                    )
                    tdSql.checkResultsByArray(sql, expected, retry=1)

            for hint in ("", "/*+ JOIN_ALGO(HASH) */"):
                sql = (f"select {hint} a.v,b.v from {a} join {b} "
                       "on a.ts=b.ts and a.k=b.k")
                tdSql.checkResultsByArray(sql, [(3, 3)], retry=1)
            for join, rows in (("semi", [(3,)]), ("anti", [(1,), (2,), (4,)])):
                sql = (f"select a.v from {a} left {join} join {b} "
                       "on a.ts=b.ts and a.k=b.k order by a.v")
                tdSql.checkResultsByArray(sql, rows, retry=1)

            for op, matches in (
                (">", [1] if left == ms_db else [2, 4]),
                ("<", [2, 4] if left == ms_db else [1]),
                ("!=", [1, 2, 4]),
            ):
                sql = (f"select /*+ JOIN_ALGO(THETA) */ a.v from {a} join {b} "
                       f"on a.ts=b.ts and a.k{op}b.k order by a.v")
                tdSql.checkResultsByArray(sql, [(v,) for v in matches], retry=1)

            for cond, matches in (
                ("", [1, 2, 3, 4]),
                ("on a.ts = b.ts", [1, 2, 3, 4]),
                ("on timetruncate(a.ts, 1a) >= b.ts", [1, 2, 3, 4]),
                ("on a.ts > b.ts", [None, 1, 2, 3]),
                ("on a.ts < b.ts", [2, 3, 4, None]),
            ):
                sql = (f"select a.v,b.v from {a} left asof join {b} {cond} "
                       "order by a.v")
                tdSql.checkResultsByArray(
                    sql, list(enumerate(matches, 1)), retry=1
                )

        a, b = f"{ms_db}.keys_t a", f"{ns_db}.keys_t b"
        source = f"from {a} join {b} on a.ts=b.ts"
        for row, second, fraction in (
            (1, "2262-04-11T23:47:16", "855"),
            (2, "1677-09-21T00:12:43", "145"),
        ):
            for suffix, expected in (("000000", 1), ("000001", 0)):
                literal = f"'{second}.{fraction}{suffix}Z'"
                tdSql.checkResultsByArray(
                    f"select case {literal} when a.k then 1 when b.k then 2 "
                    f"else 0 end, case cast({literal} as nchar(32)) "
                    f"when b.k then 2 when a.k then 1 else 0 end "
                    f"{source} where a.v={row}", [(expected, expected)],
                    retry=1,
                )
        tdSql.error(f"select case 'invalid' when a.k then 1 when b.k then 2 "
                    f"end {source}", expectedErrno=0x0127)
        tdSql.error(f"select __timestamp_join_key(k, 0) from {ms_db}.keys_t",
                    expectedErrno=0x264F)
        tables = f"({a} join {b} on a.ts=b.ts) join {ms_db}.keys_t c"
        sql = (f"select /*+ JOIN_ALGO(MERGE) */ a.v,b.v,c.v from {tables} "
               "on a.ts=b.ts and b.ts=c.ts order by a.v")
        tdSql.query("explain " + sql)
        joins = [str(row[0]) for row in tdSql.queryResult if "algo=" in row[0]]
        assert len(joins) >= 2 and "algo=Merge" in joins[0], joins
        expected = [(i, i, i) for i in range(1, 5)]
        tdSql.checkResultsByArray(sql, expected, retry=1)

        sql = (f"select a.v,b.v from {a} join {b} "
               "on a.ts=b.ts and CAST(a.v+1 AS BIGINT)=b.v")
        tdSql.query("explain " + sql)
        assert any("algo=Hash" in row[0] for row in tdSql.queryResult)
        tdSql.query(sql, queryTimes=1)
        tdSql.checkRows(0)

        for left, right in ((ms_db, ms_db), (ms_db, ns_db), (ns_db, ms_db)):
            tables = f"{left}.keys_t a {{}} {right}.keys_t b"
            for condition in ("a.ts=b.ts", "a.ts=b.k", "a.k=b.ts"):
                sql = ("select a.v from " + tables.format("left window join")
                       + f" on {condition} window_offset(-1a,1a)")
                tdSql.error(sql, expectedErrno=0x2703)
            tables = tables.format("left asof join")
            for condition in ("a.ts=b.k", "a.k=b.ts"):
                sql = (f"select a.v from {tables} on a.ts>=b.ts "
                       f"and {condition}")
                tdSql.error(sql, expectedErrno=0x0733)

        sql = (f"select /*+ JOIN_ALGO(THETA) */ a.v from {ms_db}.keys_t a "
               f"join {ns_db}.keys_t b on a.ts=b.ts and "
               "timetruncate(a.k, 1a) > b.k order by a.v")
        tdSql.checkResultsByArray(sql, [(1,)], retry=1)

        tdSql.execute(
            f"insert into {ms_db}.keys_t values ({origin + 5}, 0, 5)"
        )
        tdSql.execute(
            f"insert into {ns_db}.keys_t values "
            f"({(origin + 5) * 1000000 + 1}, 0, 5)"
        )
        tables = f"{ms_db}.keys_t a left asof join {ns_db}.keys_t b"
        for op, match in (("=", None), (">=", 4), ("<=", 5)):
            sql = (f"select b.v from {tables} on a.ts {op} b.ts "
                   "where a.v = 5")
            tdSql.checkResultsByArray(sql, [(match,)], retry=1)

    def check_window_cross_precision_bounds(self, ms_db, ns_db):
        for db in (ms_db, ns_db):
            tdSql.execute(
                f"create table {db}.bounds (ts timestamp, k timestamp, v int)"
            )
        tdSql.execute(
            f"insert into {ms_db}.bounds values "
            "(1767225600123, 9223372036855, 1) "
            "(1767225600124, -9223372036855, 2)"
        )
        tdSql.execute(
            f"insert into {ns_db}.bounds values "
            "(1767225600123000000, 9223372036854775806, 1) "
            "(1767225600124000000, -9223372036854775807, 2)"
        )
        for probe, build, offsets in (
            (ms_db, ns_db, ((-1, -224194), (1, 224193))),
            (ns_db, ms_db, ((1, 224194), (-1, -224193))),
        ):
            for key, (miss, hit) in enumerate(offsets, 1):
                sql = (
                    f"select a.v, b.v from {probe}.bounds a left window join "
                    f"{build}.bounds b on a.v = b.v window_time(a.k, b.k) "
                )
                for offset, expected in ((miss, None), (hit, key)):
                    tdSql.checkResultsByArray(
                        sql + f"window_offset({offset}b, {offset}b) "
                        f"where a.v = {key}",
                        [(key, expected)],
                        retry=1,
                    )

        for key, miss, hit in ((1, (2, 3), (0, 2)), (2, (-3, -2), (-2, 0))):
            sql = (
                f"select a.v, b.v from {ns_db}.bounds a left window join "
                f"{ns_db}.bounds b on a.v = b.v window_time(a.k, b.k) "
            )
            for (lo, hi), expected in ((miss, None), (hit, key)):
                start = f"{lo}b" if lo else "0s"
                end = f"{hi}b" if hi else "0s"
                tdSql.checkResultsByArray(
                    sql + f"window_offset({start}, {end}) where a.v = {key}",
                    [(key, expected)],
                    retry=1,
                )
        tdSql.error(
            f"select a.v from {ns_db}.bounds a left window join "
            f"{ns_db}.bounds b window_offset(-9223372036854775807s, 0s)",
            expectedErrno=0x2605,
        )

    def check_window_cross_precision_desc_blocks(self, ms_db, us_db):
        probe = f"{ms_db}.block_probe"
        build = f"{us_db}.block_build"
        for table in (probe, build):
            tdSql.execute(f"create table {table} (ts timestamp, v int)")

        probe_ts = 1767225600123
        match_ts = probe_ts * 1000 - 1
        tdSql.execute(f"insert into {probe} values ({probe_ts}, 1)")
        # Separate file sets put the matching row at the start of the second
        # block in a descending scan. All rows in the first block are later.
        for end in (match_ts, match_ts + 172800000000):
            values = " ".join(f"({end - i}, {i})" for i in range(20))
            tdSql.execute(f"insert into {build} values {values}")
        tdSql.execute(f"flush database {us_db}")
        tdSql.checkResultsByFunc(
            f"show table distributed {build}",
            lambda: any("Total_Blocks=[2]" in row[0]
                        for row in tdSql.queryResult),
            retry=15,
        )

        sql = (
            "select a.v, cast(b.ts as bigint) from "
            f"(select ts, v from {probe} order by ts desc) a "
            f"left window join {build} b window_offset(-1u, -1u)"
        )
        tdSql.query("explain " + sql)
        assert any(
            "Left Window Join" in row[0] and "input_order=desc" in row[0]
            for row in tdSql.queryResult
        ), tdSql.queryResult
        tdSql.checkResultsByArray(sql, [(1, match_ts)], retry=1)

    def test_8_13_window_join_cross_precision(self):
        """Match WINDOW JOIN time keys at the finer input precision.

        Check LEFT and RIGHT joins, default and explicit time keys, and
        inclusive microsecond and nanosecond offsets across databases.
        Verify cross-precision ASOF ordering and ordinary JOIN comparisons.
        Verify matched and unmatched rows at both integer boundaries.
        Match the first row of the next build block in descending order.
        Require matching primary timestamps for stream and query inserts.
        Preserve ordinary timestamp ticks, selection and notification filters.
        Reject overflowing offsets even in UNION ALL branches with LIMIT 0.
        Reject invalid units with and without LIMIT 0.

        Since: v3.4.4.0

        Labels: common,ci

        History:
            - 2026-11-27 Tony Zhang Added mixed-precision WINDOW JOIN coverage
        """
        self.do_window_cross_precision()

    def do_window_offset_query_wrappers(self):
        ms_db = "window_offset_wrappers_ms"
        us_db = "window_offset_wrappers_us"
        try:
            for db, precision in ((ms_db, "ms"), (us_db, "us")):
                tdSql.execute(f"drop database if exists {db}")
                tdSql.execute(f"create database {db} precision '{precision}'")
                tdSql.execute(f"create table {db}.t (ts timestamp, v int)")
            tdSql.execute(f"create table {ms_db}.dst (ts timestamp, v int)")
            tdSql.execute(f"insert into {ms_db}.t values (1767225600123, 1)")

            for db in (us_db, ms_db):
                window = (
                    f"from ({ms_db}.t a join {ms_db}.t b on a.ts = b.ts) "
                    f"left window join {db}.t c window_offset(0s, 1u)"
                )
                explain = f"explain select a.v {window} where 0 = 1"
                insert = (
                    f"insert into {ms_db}.dst "
                    f"select ts, (select a.v {window} limit 0) from {ms_db}.t"
                )
                union = (f"insert into {ms_db}.dst select a.ts,a.v {window} "
                         f"where 0=1 union all select ts,v from {ms_db}.t")
                if db == us_db:
                    tdSql.query(explain)
                    tdSql.checkRows(0)
                    tdSql.execute(insert, queryTimes=1)
                    tdSql.query(f"select v from {ms_db}.dst")
                    tdSql.checkRows(1)
                    tdSql.checkData(0, 0, None)
                    tdSql.execute(union, queryTimes=1)
                    tdSql.checkResultsByArray(f"select v from {ms_db}.dst",
                                              [(1,)], retry=1)
                else:
                    tdSql.error(union, expectedErrno=0x2673)
                    tdSql.error(explain, expectedErrno=0x2673)
                    tdSql.error(insert, expectedErrno=0x2673)
        finally:
            for db in (us_db, ms_db):
                tdSql.execute(f"drop database if exists {db}")
        print("WINDOW_OFFSET in EXPLAIN and INSERT ...... [ passed ]")

    def test_8_14_window_offset_query_wrappers(self):
        """Validate deferred WINDOW_OFFSET in EXPLAIN and INSERT SELECT.

        Accept microsecond offsets for mixed precisions and reject them when
        both time keys use milliseconds, even for empty inputs.

        Since: v3.4.4.0

        Labels: common,ci

        History:
            - 2026-11-27 Tony Zhang Added deferred offset validation coverage
        """
        self.do_window_offset_query_wrappers()

    def do_window_offset_after_union_pruning(self):
        db = "window_offset_union_pruning"
        try:
            tdSql.execute(f"drop database if exists {db}")
            tdSql.execute(f"create database {db} precision 'ms'")
            tdSql.execute(f"create table {db}.t (ts timestamp, v int)")
            tdSql.execute(f"insert into {db}.t values (1767225600123, 1)")
            sql = (
                f"select x.v, c.v from (select a.ts, a.v from {db}.t a "
                f"join {db}.t b on a.ts = b.ts where 0 = 1 union all "
                f"select ts, v from {db}.t) x left window join {db}.t c "
            )
            tdSql.checkResultsByArray(
                sql + "window_offset(0s, 1a)", [(1, 1)], retry=1
            )
            tdSql.query(sql + "window_offset(0s, 1a) limit 0")
            tdSql.checkRows(0)
            inner = (f"select a.v from ({db}.t a join {db}.t b on a.ts=b.ts) "
                     f"left window join {db}.t c "
                     "window_offset(0s, {offset}) where a.v=o.v limit 0")
            outer = (f"select case when 1=0 then ({inner}) else 7 end "
                     f"from {db}.t o")
            tdSql.checkResultsByArray(outer.format(offset="10000000000s"),
                                      [(7,)], retry=1)
            tdSql.error(outer.format(offset="1u"), expectedErrno=0x2673)
            keep = f"select (select max(v) from {db}.t), v from {db}.t"
            drop = sql + "window_offset(0s, 10000000000s) where 0=1"
            tdSql.checkResultsByArray(
                f"{drop} union all {keep}", [(1, 1)], retry=1
            )
            tdSql.error(
                f"{sql}window_offset(0s, 1u) where 0=1 union all {keep}",
                expectedErrno=0x2673,
            )
            for limit in ("", " limit 0"):
                tdSql.error(
                    sql + "window_offset(0s, 1u)" + limit,
                    expectedErrno=0x2673,
                )
        finally:
            tdSql.execute(f"drop database if exists {db}")
        print("WINDOW_OFFSET after UNION ALL pruning .... [ passed ]")

    def test_8_15_window_offset_after_union_pruning(self):
        """Validate the surviving WINDOW JOIN after UNION ALL pruning.

        Prune the only UNION ALL branch with a nested join, then check that
        the outer window binds its time keys and rejects invalid units.

        Since: v3.4.4.0

        Labels: common,ci

        History:
            - 2026-11-27 Tony Zhang Covered the surviving window after pruning
        """
        self.do_window_offset_after_union_pruning()

    def do_stream_window_offset_before_union_pruning(self):
        db = "window_offset_stream"
        created_snode = False
        try:
            tdSql.execute(f"drop database if exists {db}")
            tdSql.execute(f"create database {db} precision 'ms'")
            tdSql.execute(f"create table {db}.t (ts timestamp, v int)")
            tdSql.query("show snodes")
            if tdSql.getRows() == 0:
                tdSql.execute("create snode on dnode 1")
                created_snode = True
            sql = (
                f"create stream {db}.s count_window(1) from {db}.t "
                f"into {db}.dst as select ts, v from ("
                f"select a.ts, a.v from ({db}.t a join {db}.t b "
                f"on a.ts = b.ts) left window join {db}.t c "
                "window_offset(0s, {offset}) where 0 = 1 union all "
                f"select ts, v from {db}.t) q"
            )
            tdSql.error(sql.format(offset="1u"), expectedErrno=0x2673)
            tdSql.execute(sql.format(offset="10000000000s"), queryTimes=1)
            tdSql.execute(f"drop stream {db}.s")
        finally:
            try:
                tdSql.execute(f"drop database if exists {db}")
            finally:
                if created_snode:
                    tdSql.execute("drop snode on dnode 1")
        print("Stream WINDOW_OFFSET before pruning ...... [ passed ]")

    def test_8_16_stream_window_offset_before_union_pruning(self):
        """Validate WINDOW_OFFSET before pruning stream calculation branches.

        An empty UNION ALL operand contains a nested millisecond WINDOW JOIN.
        Reject a microsecond offset and accept a large offset that fits at
        millisecond precision.

        Since: v3.4.4.0

        Labels: common,ci

        History:
            - 2026-11-27 Tony Zhang Covered deferred offsets in stream queries
        """
        self.do_stream_window_offset_before_union_pruning()

    def test_8_17_cross_precision_join_types(self):
        """Compare all JOIN types on ms/us, ms/ns and us/ns primary keys.

        Check both input orders, sub-tick differences and values outside the
        nanosecond range. Use Python integer timestamps as the exact oracle.

        Since: v3.4.4.0

        Labels: common,ci
        """
        self.do_cross_precision_join_types()

    def do_cross_precision_join_types(self):
        precisions = (("ms", 1000000), ("us", 1000), ("ns", 1))
        try:
            for precision, _ in precisions:
                tdSql.execute(f"drop database if exists join_keys_{precision}")
                keep = 36500 if precision == "ns" else 365000
                tdSql.execute(
                    f"create database join_keys_{precision} vgroups 1 "
                    f"precision '{precision}' keep {keep}"
                )
            for idx, (coarse, nc) in enumerate(precisions):
                for fine, nf in precisions[idx + 1:]:
                    origin = 1767225600000000000
                    base, ratio = origin // nc, nc // nf
                    left = [base, base + 2, base + 5]
                    right = [base * ratio - 1, base * ratio,
                             (base + 2) * ratio + 1, (base + 4) * ratio]
                    if coarse == "ms" and fine == "ns":
                        # A signed 64-bit product would wrap onto a real row.
                        left.extend([-16679518473709, 9223372036855, -1, 0])
                        right.extend([1767225600000551616, -ratio - 1,
                                      -ratio, -ratio + 1, -1, 0, 1])
                    inputs = []
                    for prec, unit, keys in ((coarse, nc, left),
                                             (fine, nf, right)):
                        table = f"join_keys_{prec}.t_{coarse}_{fine}"
                        tdSql.execute(f"create table {table} "
                                      "(ts timestamp, v int)")
                        values = " ".join(f"({t}, {i})"
                                          for i, t in enumerate(keys))
                        tdSql.execute(f"insert into {table} values {values}")
                        inputs.append((table, [t * unit for t in keys]))
                    coarse_prec = idx
                    merge_key = (
                        f"a.ts=__timestamp_scale(b.ts,{coarse_prec})"
                    )
                    self.check_primary_join_results(*inputs, merge_key)
                    merge_key = (
                        f"b.ts=__timestamp_scale(a.ts,{coarse_prec})"
                    )
                    self.check_primary_join_results(*reversed(inputs),
                                                    merge_key)
                    self.check_primary_join_dedup(coarse, fine, base, ratio)
        finally:
            for precision, _ in precisions:
                tdSql.execute(f"drop database if exists join_keys_{precision}")

    def check_primary_join_dedup(self, coarse, fine, base, ratio):
        left = f"join_keys_{coarse}.dedup_{coarse}_{fine}"
        right = f"join_keys_{fine}.dedup_{coarse}_{fine}"
        for table in (left, right):
            tdSql.execute(
                f"create table {table} (ts timestamp, fine timestamp, v int)"
            )
        tdSql.execute(
            f"insert into {left} values ({base}, null, 1) "
            f"({base + 1}, null, 2) ({base + 2}, null, 3)"
        )
        fine_base = base * ratio
        tdSql.execute(
            f"insert into {right} values ({fine_base}, {fine_base + 1}, 10) "
            f"({fine_base + ratio}, {fine_base + 2}, 20) "
            f"({fine_base + 2 * ratio + 1}, {fine_base + 3}, 30)"
        )
        join = f"from {left} a join {right} b on a.ts=b.ts"
        tdSql.checkResultsByArray(
            f"select a.v,b.v {join} order by a.v",
            [(1, 10), (2, 20)], retry=1,
        )
        projection = f"select b.fine as t {join}"
        first = f"{projection} where a.v=1"
        second = f"{projection} where a.v=2"
        for dedup in (
            f"select distinct b.fine as t {join}",
            f"{first} union {second}",
            f"select distinct t from ({projection}) j",
        ):
            tdSql.query(dedup, queryTimes=1)
            tdSql.checkRows(2)
            tdSql.checkResultsByArray(
                f"select count(*),cast(min(t) as bigint) from ({dedup}) q",
                [(2, fine_base + 1)], retry=1,
            )
        tdSql.checkResultsByArray(
            "select cast(t as bigint) "
            f"from ({first} union all {second}) q order by t",
            [(fine_base + 1,), (fine_base + 2,)], retry=1,
        )

    def test_8_18_grouped_asof_vgroups(self):
        """Check exact grouped ASOF matches across database vgroups.

        Include equal timestamps in different groups and a one-nanosecond
        difference. Check the requested order on nested, same-precision inputs.

        Since: v3.4.4.0

        Labels: common,ci
        """
        self.do_grouped_asof_vgroups()

    def do_grouped_asof_vgroups(self):
        dbs = ("join_asof_left", "join_asof_right", "join_asof_ns",
               "join_asof_multi")
        try:
            for db, prec, vgroups in zip(dbs, ("ms", "ms", "ns", "ns"),
                                         (1, 1, 1, 2)):
                tdSql.execute(f"drop database if exists {db}")
                tdSql.execute(f"create database {db} vgroups {vgroups} "
                              f"precision '{prec}'")
                tdSql.execute(f"create stable {db}.s(ts timestamp, v int) "
                              "tags(g int)")
                scale = 1000000 if prec == "ns" else 1
                ts = 1767225600000 * scale
                end = ts + 2 * scale + (prec == "ns")
                for g in (1, 2):
                    tdSql.execute(f"create table {db}.c{g} using {db}.s "
                                  f"tags({g})")
                    tdSql.execute(f"insert into {db}.c{g} values "
                                  f"({ts}, {g}) ({end}, {g + 10})")
            coarse, same, fine, multi = (db + ".s" for db in dbs)
            join = "on a.ts=b.ts and a.g=b.g order by a.ts desc, a.g"
            for left, right in ((coarse, same), (coarse, fine),
                                (coarse, multi), (multi, coarse)):
                late = [(11, 11), (12, 12)] if right == same else [
                    (11, None), (12, None)
                ]
                for inputs in ("{}", "(select ts,v,g from {} order by v desc)",
                               "(select ts,v,g from {} order by ts limit 4)"):
                    sql = (f"select a.v,b.v from {inputs.format(left)} a "
                           f"left asof join {inputs.format(right)} b {join}")
                    tdSql.checkResultsByArray(sql, late + [(1, 1), (2, 2)],
                                              retry=1)
        finally:
            for db in dbs:
                tdSql.execute(f"drop database if exists {db}")

    def check_primary_join_results(self, left, right, merge_key):
        from collections import Counter
        import operator

        lt, ls = left
        rt, rs = right
        pairs = [(i, j) for i, t in enumerate(ls)
                 for j, u in enumerate(rs) if t == u]
        missing_l = [(i, None) for i, t in enumerate(ls) if t not in rs]
        missing_r = [(None, j) for j, t in enumerate(rs) if t not in ls]

        def check(sql, expected):
            tdSql.query(sql, queryTimes=1)
            assert Counter(tdSql.queryResult) == Counter(expected), (
                sql, tdSql.queryResult, expected
            )

        for kind, cols, rows in (
            ("inner", "a.v,b.v", pairs),
            ("left", "a.v,b.v", pairs + missing_l),
            ("right", "a.v,b.v", pairs + missing_r),
            ("full", "a.v,b.v", pairs + missing_l + missing_r),
            ("left semi", "a.v", [(i,) for i, _ in pairs]),
            ("right semi", "b.v", [(j,) for _, j in pairs]),
            ("left anti", "a.v", [(i,) for i, _ in missing_l]),
            ("right anti", "b.v", [(j,) for _, j in missing_r]),
        ):
            for hint in ("", "/*+ JOIN_ALGO(MERGE) */",
                         "/*+ JOIN_ALGO(HASH) */", "/*+ JOIN_ALGO(THETA) */"):
                sql = (f"select {hint} {cols} from {lt} a {kind} join {rt} b "
                       "on a.ts = b.ts")
                check(sql, rows)
            if kind in ("left", "right", "full"):
                sql = (f"select /*+ MERGE_JOIN() */ {cols} "
                       f"from {lt} a {kind} join {rt} b "
                       f"on {merge_key} and a.ts=b.ts")
                tdSql.query(f"explain {sql}", queryTimes=1)
                assert any("algo=Merge" in row[0]
                           for row in tdSql.queryResult), tdSql.queryResult
                check(sql, rows)

        truncated = [(i, j) for i, t in enumerate(ls)
                     for j, u in enumerate(rs) if t // 1000000 == u // 1000000]
        for algo in ("MERGE", "HASH", "THETA"):
            sql = (f"select /*+ JOIN_ALGO({algo}) */ a.v,b.v from {lt} a "
                   f"join {rt} b on ")
            check(sql + "timetruncate(a.ts,1a)=timetruncate(b.ts,1a)",
                  truncated)
            check(sql + "a.ts=b.ts and a.v+1=b.v",
                  [(i, j) for i, j in pairs if i + 1 == j])

        check(f"select a.v,b.v from {lt} a cross join {rt} b",
              [(i, j) for i in range(len(ls)) for j in range(len(rs))])
        check(f"select a.v,b.v from {lt} a, {rt} b where a.ts = b.ts", pairs)
        for side in ("left", "right"):
            window = f"select a.v,b.v from {lt} a {side} window join {rt} b"
            check(window + " window_offset(0s,0s)",
                  pairs + (missing_l if side == "left" else missing_r))
            probe, build = (ls, rs) if side == "left" else (rs, ls)
            for op, compare in (("=", operator.eq), ("<", operator.lt),
                                ("<=", operator.le), (">", operator.gt),
                                (">=", operator.ge)):
                rows = []
                for i, t in enumerate(probe):
                    candidates = []
                    for j, u in enumerate(build):
                        a, b = (t, u) if side == "left" else (u, t)
                        if compare(a, b):
                            candidates.append((abs(t - u), j))
                    matches = [j for _, j in sorted(candidates)[:2]] or [None]
                    rows.extend((i, j) if side == "left" else (j, i)
                                for j in matches)
                sql = (f"select a.v,b.v from {lt} a {side} asof join {rt} b "
                       f"on a.ts {op} b.ts jlimit 2")
                check(sql, rows)

    def test_8_19_timestamp_set_precision_boundaries(self):
        """Preserve timestamp values at mixed-precision set boundaries.

        Check exact IN and NOT IN through sets and simple derived tables.
        Check ASC and DESC limits on ordinary and primary timestamp keys.
        Evaluate timestamp sort expressions before selecting set members.
        Verify that a NULL operand preserves the timestamp result precision.
        Reject overflow when a result genuinely requires nanosecond precision.

        Since: v3.4.4.0

        Labels: common,ci

        History:
            - 2026-12-04 Tony Zhang Covered timestamp set precision boundaries
        """
        self.do_timestamp_set_precision_boundaries()

    def do_timestamp_set_precision_boundaries(self):
        from ctypes import POINTER, c_int64, c_void_p, cast
        from taos.cinterface import (
            taos_fetch_fields_e, taos_fetch_row_raw, taos_result_precision,
        )

        fine_db = "timestamp_set_ns"
        inputs = (
            ("timestamp_set_ms", "ms", 0, 10**6),
            ("timestamp_set_us", "us", 1, 10**3),
            (fine_db, "ns", 2, 1),
        )
        maximum = 2**63 - 1
        try:
            for db, unit, _, _ in inputs:
                tdSql.execute(f"drop database if exists {db}")
                tdSql.execute(
                    f"create database {db} precision '{unit}' keep 36500"
                )
                tdSql.execute(
                    f"create table {db}.t (ts timestamp, k timestamp, v int)"
                )
            tdSql.execute(
                f"insert into {fine_db}.t values "
                f"(1767225600000000000, {maximum}, 1)"
            )
            for db, _, precision, factor in inputs[:2]:
                boundary = maximum // factor
                values = (boundary + 1, boundary + 2, -boundary - 1)
                rows = " ".join(
                    f"({1767225600000000000 // factor + i}, {value}, {i})"
                    for i, value in enumerate(values, 1)
                )
                tdSql.execute(f"insert into {db}.t values {rows}")
                coarse = f"select k from {db}.t"
                fine = f"select k from {fine_db}.t"
                for union in ("union all", "union"):
                    for fine_filter in (" where 1=0", ""):
                        keys = f"{coarse} {union} {fine}{fine_filter}"
                        tdSql.checkResultsByArray(
                            f"select k in ({keys}), k not in ({keys}) "
                            f"from {db}.t order by v",
                            [(True, False)] * len(values), retry=1,
                        )
                    keys = f"{coarse} {union} {fine} where 1=0"
                    tdSql.checkResultsByArray(
                        f"select k in ({keys}), k not in ({keys}) "
                        f"from {fine_db}.t", [(False, True)], retry=1,
                    )
                    nullable = f"select null as k from {fine_db}.t"
                    for left, right in ((coarse, nullable), (nullable, coarse)):
                        tdSql.cursor.execute(f"{left} {union} {right}")
                        result = tdSql.cursor._result
                        assert taos_result_precision(result) == precision
                        assert taos_fetch_fields_e(result)[0].precision == (
                            precision
                        )
                        actual = []
                        while row := taos_fetch_row_raw(result):
                            cell = cast(row, POINTER(c_void_p))[0]
                            actual.append(c_int64.from_address(cell).value
                                          if cell else None)
                        assert actual.count(None) == 1
                        assert sorted(v for v in actual if v is not None) == (
                            sorted(values)
                        )
                    for value_id in (1, 3):
                        tdSql.error(
                            f"{coarse} where v={value_id} {union} {fine}",
                            expectedErrno=0x060B,
                        )
                keys = f"{coarse} union all {fine} where 1=0"
                for key, first, last in (("k", 3, 2), ("ts", 1, 3)):
                    ordered = keys.replace("select k", f"select {key}")
                    for order, match in (("asc", first), ("desc", last)):
                        top = f"{ordered} order by {key} {order} limit 1"
                        tdSql.checkResultsByArray(
                            f"select v from {db}.t where {key} in ({top})",
                            [(match,)], retry=1,
                        )
                for order, offset, match in (
                    ("asc", 0, 3), ("desc", 0, 2), ("desc", 1, 1),
                ):
                    members = (
                        f"select q.k from ({coarse} union all {fine}) q "
                        "where q.k is not null "
                        f"order by q.k {order} limit 1 offset {offset}"
                    )
                    expected = [(i == match, i != match) for i in (1, 2, 3)]
                    tdSql.checkResultsByArray(
                        f"select k in ({members}), k not in ({members}) "
                        f"from {db}.t order by v", expected, retry=1,
                    )
                for union in ("union", "union all"):
                    ordered = (
                        f"select ts k from {db}.t {union} "
                        f"select ts from {fine_db}.t "
                        "order by -cast(k as bigint) limit 1 offset 1"
                    )
                    for members in (
                        ordered,
                        f"select q.k from ({ordered}) q where q.k is not null",
                        f"({ordered}) union all select ts from {fine_db}.t",
                    ):
                        tdSql.checkResultsByArray(
                            f"select ts in ({members}), ts not in ({members}) "
                            f"from {db}.t order by v",
                            [(False, True), (True, False), (False, True)],
                            retry=1,
                        )
                tagged = keys.replace("select k", "select v,k")
                for derived in (
                    f"select k from ({keys}) q",
                    f"select q.k from ({keys}) q where q.k is not null",
                    f"select distinct q.k from ({tagged}) q "
                    "where q.k is not null and q.v > 0",
                    f"select t from (select k as t from ({keys}) q) p",
                ):
                    tdSql.checkResultsByArray(
                        f"select k in ({derived}), k not in ({derived}) "
                        f"from {db}.t order by v",
                        [(True, False)] * len(values), retry=1,
                    )
                    tdSql.checkResultsByArray(
                        f"select k in ({derived}) from {fine_db}.t",
                        [(False,)], retry=1,
                    )
                subset = (f"select q.k from ({tagged}) q "
                          "where q.k is not null and q.v=1")
                tdSql.checkResultsByArray(
                    f"select k in ({subset}), k not in ({subset}) "
                    f"from {db}.t order by v",
                    [(True, False), (False, True), (False, True)], retry=1,
                )
                nullable = (f"{keys} union all select cast(null as timestamp) "
                            f"from {fine_db}.t")
                for predicate, expected in (
                    ("q.k is null", (None, None)),
                    ("q.k is null and q.k is not null", (False, True)),
                ):
                    keys_sql = f"select q.k from ({nullable}) q where "
                    members = keys_sql + predicate
                    tdSql.checkResultsByArray(
                        f"select k in ({members}), k not in ({members}) "
                        f"from {db}.t order by v",
                        [expected] * len(values), retry=1,
                    )
            coarse_db, middle_db = inputs[0][0], inputs[1][0]
            inner = (
                f"select k from {coarse_db}.t union all "
                f"select k from {middle_db}.t where 1=0"
            )
            for op in ("union", "union all"):
                tdSql.cursor.execute(
                    f"select ts as t1,ts as t2 from {coarse_db}.t "
                    f"where v=1 {op} "
                    f"select a.ts,b.ts from {middle_db}.t a "
                    f"join {fine_db}.t b on a.v=b.v where a.v=1"
                )
                result = tdSql.cursor._result
                fields = taos_fetch_fields_e(result)
                assert [f.precision for f in fields] == [1, 2]
                start = 1767225600000000000
                expected = [(start // 1000 + 1, start),
                            (start // 1000 + 1000, start + 1000000)]
                raw = []
                while row := taos_fetch_row_raw(result):
                    cells = cast(row, POINTER(c_void_p))
                    raw.append(tuple(c_int64.from_address(c).value
                                     for c in cells[:2]))
                assert sorted(raw) == expected, raw
            nested = (
                f"({inner}) union select k from {fine_db}.t "
                "where 1=0 order by k desc limit 1"
            )
            tdSql.checkResultsByArray(
                f"select k in ({nested}) from {coarse_db}.t order by v",
                [(False,), (True,), (False,)], retry=1,
            )
        finally:
            for db, _, _, _ in inputs:
                tdSql.execute(f"drop database if exists {db}")

    # Group 9: Regression (FS section 4.2 unchanged scenarios)

    def test_9_1_no_order_by_supertable(self):
        """TC-9.1 No ORDER BY, multi-vgroup supertable — result unchanged by optimization

        Compare unordered supertable inputs with timestamp-ordered inputs and verify equal join counts.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1) a "
            "join "
            "(select ts, val from stb1) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

    def test_9_2_order_by_ts_regression(self):
        """TC-9.2 ORDER BY ts — regression, result unchanged

        Execute a daily TIMETRUNCATE join over timestamp-ordered supertable inputs and verify one aggregate row.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        expected_count = self._daily_join_count()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expected_count)

    def test_order_by_alias_collision_is_rejected(self):
        """Duplicate projection aliases must not select an arbitrary sort key.

        Verify that ORDER BY reports an error when a timestamp and a value column
        share the same projection alias.

        Since: v3.4.2.0
        """
        self._prepare_sort_data()
        tdSql.error(
            "select ts as dup, val as dup from ct1 order by dup"
        )

    def test_self_join_primary_timestamp_aliases(self):
        """Self-join aliases must remain bound to their respective input sides.

        Join two subqueries that alias their primary timestamps as join_ts and
        check that the self-join returns all five matching rows.

        Since: v3.4.2.0
        """
        self._prepare_sort_data()
        tdSql.query(
            "select a.join_ts, b.join_ts from "
            "(select ts as join_ts, val from ct1 order by join_ts) a join "
            "(select ts as join_ts, val from ct1 order by join_ts) b "
            "on a.join_ts = b.join_ts order by a.join_ts"
        )
        tdSql.checkRows(5)

    def test_expression_alias_is_not_primary_timestamp_order(self):
        """An expression alias must not be treated as a raw primary timestamp.

        Join two subqueries ordered by an alias of ts + 0 and check that all five
        rows match without relying on raw primary-timestamp ordering.

        Since: v3.4.2.0
        """
        self._prepare_sort_data()
        tdSql.query(
            "select a.expr_ts, b.expr_ts from "
            "(select ts + 0 as expr_ts, val from ct1 order by expr_ts) a join "
            "(select ts + 0 as expr_ts, val from ct1 order by expr_ts) b "
            "on a.expr_ts = b.expr_ts order by a.expr_ts"
        )
        tdSql.checkRows(5)

    def test_9_3_plain_ts_join_regression(self):
        """TC-9.3 Plain a.ts = b.ts join — 15 self-match rows (3 child tables x 5 rows)

        Verify that a primary-timestamp self-join returns fifteen matches across three child tables.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        # stb1 has 15 unique timestamps; self-join on ts = ts yields 15 rows
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on a.ts = b.ts;"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 15)

    def test_9_4_single_table_join_regression(self):
        """TC-9.4 Single regular tables — naturally sorted, optimization does not affect

        Compare mismatched truncation timezones with raw timestamp ordering for two regular tables.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from t1 order by ts) a "
            "join "
            "(select ts, val from t2 order by ts) b "
            "on timetruncate(a.ts, 1d, 1) = timetruncate(b.ts, 1d, 1);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from t1 order by timetruncate(ts, 1d, 0)) a "
            "join "
            "(select ts, val from t2 order by timetruncate(ts, 1d, 0)) b "
            "on timetruncate(a.ts, 1d, 1) = timetruncate(b.ts, 1d, 1);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

    def test_9_5_hash_join_not_affected(self):
        """TC-9.5 hash_join hint — sort order is irrelevant, result is correct

        Hash join (when the hint is accepted) does not rely on sort order, so
        ORDER BY val subqueries should produce the same count as ORDER BY ts.
        If the hint is silently ignored, the optimized merge-join path is taken
        instead and the result is still correct.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Created for JOIN TIMETRUNCATE sort optimization
        """
        self._prepare_sort_data()
        # Reference count with ORDER BY ts
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from stb1 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        baseline = tdSql.getData(0, 0)

        # hash_join hint + ORDER BY val — result must equal baseline regardless
        # of whether the hint is accepted or silently ignored
        tdSql.query(
            "select /*+ hash_join(a, b) */ count(*) from "
            "(select ts, val from stb1 order by val) a "
            "join "
            "(select ts, val from stb1 order by val) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

        # The hint may be ignored by the optimizer path used in this suite.
        # This regression only requires the query result to remain stable.

    def test_9_6_cross_precision_subquery_order_by_val(self):
        """TC-9.6 Cross-precision join with subquery ORDER BY val stays stable

        Compare cross-precision joins with subquery ordering and limits against the expected answer file.

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-16 Added cross-precision ORDER BY/LIMIT result coverage
        """
        self._prepare_cross_precision_data()

        sql_file = etool.curFile(__file__, "in/test_join_ts_sort_cross_precision.in")
        ans_file = etool.curFile(__file__, "ans/test_join_ts_sort_cross_precision.ans")
        tdCom.compare_testcase_result(
            sql_file, ans_file, "test_join_ts_sort_cross_precision"
        )

    # ══════════════════════════════════════════════════════════════════════════
    # M. Additional scenarios converted from merged_all.in
    # ══════════════════════════════════════════════════════════════════════════

    def test_M1_upgrade_to_ts_row_detail(self):
        """TC-M1 Verify per-row data after tz-mismatch fix (ORDER BY vs ON tz differ)

        After optimization the sort key is upgraded to ts, so result rows must match
        those from an equivalent ORDER BY ts + same ON condition query.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Converted from merged_all.in test_upgrade_to_ts
        """
        self._prepare_sort_data()
        # Reference: ORDER BY ts + ON tz=1 same-side
        tdSql.query(
            "select a.ts, a.val, b.val from "
            "(select ts, val from t1 order by ts) a "
            "join "
            "(select ts, val from t2 order by ts) b "
            "on timetruncate(a.ts, 1d, 1) = timetruncate(b.ts, 1d, 1) "
            "order by a.ts, b.ts;"
        )
        ref_rows = tdSql.queryRows
        ref_data = [(tdSql.getData(i, 0), tdSql.getData(i, 1), tdSql.getData(i, 2))
                    for i in range(ref_rows)]

        # Test: ORDER BY tt(tz=0) + ON tz=1 cross-tz
        tdSql.query(
            "select a.ts, a.val, b.val from "
            "(select ts, val from t1 order by timetruncate(ts, 1d, 0)) a "
            "join "
            "(select ts, val from t2 order by timetruncate(ts, 1d, 1)) b "
            "on timetruncate(a.ts, 1d, 1) = timetruncate(b.ts, 1d, 1) "
            "order by a.ts, b.ts;"
        )
        tdSql.checkRows(ref_rows)
        for i in range(ref_rows):
            tdSql.checkData(i, 0, ref_data[i][0])
            tdSql.checkData(i, 1, ref_data[i][1])
            tdSql.checkData(i, 2, ref_data[i][2])

    def test_M2_dir_limit_desc_subquery(self):
        """TC-M2 Subquery ORDER BY ts DESC LIMIT N + join — direction preserved

        Execute a join over two descending subqueries limited to two rows and verify one aggregate row.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Converted from merged_all.in test_dir_limit_extra
        """
        self._prepare_sort_data()
        # Both sides DESC LIMIT 2 — optimization inserts ts sort preserving DESC
        tdSql.query(
            "select count(*) from "
            "(select ts, val from t1 order by ts desc limit 2) a "
            "join "
            "(select ts, val from t2 order by ts desc limit 2) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)

    def test_M2_1_dir_limit_mixed_desc_asc_subquery(self):
        """TC-M2.1 Mixed DESC/ASC subquery LIMIT + join — result set preserved

        Combine descending and ascending subquery limits and verify a join count of two.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-09 Converted from merged_all.in mixed direction LIMIT case
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from t1 order by ts desc limit 2) a "
            "join "
            "(select ts, val from t2 order by ts limit 2) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 2)

    def test_M3_groupby_subquery_join(self):
        """TC-M3 GROUP BY subquery join — aggregated subquery can participate in join

        Aggregate each input by daily timestamp buckets, join the aggregates, and verify one count row.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Converted from merged_all.in test_groupby_join
        """
        self._prepare_sort_data()
        # Aggregate to day-level, then join on day.
        # Note: TDengine GROUP BY does not accept aliases defined in the same SELECT;
        # use the full expression instead.
        tdSql.query(
            "select count(*) from "
            "(select timetruncate(ts, 1d) as gts, sum(val) as s "
            " from ct1 group by timetruncate(ts, 1d) order by gts) a "
            "join "
            "(select timetruncate(ts, 1d) as gts, sum(val) as s "
            " from ct2 group by timetruncate(ts, 1d) order by gts) b "
            "on a.gts = b.gts;"
        )
        tdSql.checkRows(1)

    def test_M4_no_ts_condition_in_on_supported(self):
        """TC-M4 JOIN ON x.val = y.val — Hash Join accepts column equality

        Verify that ordinary value equality is accepted as a join condition without primary-timestamp equality.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-06-30 Converted from merged_all.in test_non_child_time_in_on
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from ct1 order by ts) a "
            "join "
            "(select ts, val from ct2 order by ts) b "
            "on a.val = b.val;"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)

    def test_M5_supertable_to_child_timetruncate_join(self):
        """TC-M5 Supertable subquery joins child-table subquery on TIMETRUNCATE(ts)

        Join a supertable subquery to a child-table subquery on daily buckets and verify a positive count.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-09 Converted from merged_all.in supertable/child case
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from stb1 order by ts) a "
            "join "
            "(select ts, val from ct2 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        assert tdSql.getData(0, 0) > 0

    def test_M6_mixed_val_and_cast_order(self):
        """TC-M6 Mixed ORDER BY val and ORDER BY CAST(ts AS BIGINT)

        Mix value ordering with CAST timestamp ordering and compare the join count with the timestamp baseline.

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-09 Converted from merged_all.in mixed expression case
        """
        self._prepare_sort_data()
        tdSql.query(
            "select count(*) from "
            "(select ts, val from t1 order by ts) a "
            "join "
            "(select ts, val from t2 order by ts) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        baseline = tdSql.getData(0, 0)

        tdSql.query(
            "select count(*) from "
            "(select ts, val from t1 order by val) a "
            "join "
            "(select ts, val from t2 order by cast(ts as bigint)) b "
            "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d);"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, baseline)

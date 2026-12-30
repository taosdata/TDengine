# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can redistribute it and/or modify it
# under the terms of the GNU Affero General Public License, version 3 or
# later ("AGPL"), as published by the Free Software Foundation.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

"""Parallel-query configuration matrix.

One pytest case owns the whole data set and all configuration transitions;
the individual checks are data-driven values inside that case.
"""

import parallel_query_common as pq
from new_test_framework.utils import tdLog, tdSql

CFG_SQL = (
    f"SELECT ts, id, c1, c2, c3, val, st, flag, g FROM {pq.NATIVE_DB}.n1 "
    f"WHERE ts >= {pq.BASE_TS} AND ts < {pq.BASE_TS + 3_600_000} ORDER BY ts"
)


class TestPq01Config:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_native()
        cls.saved = {
            "queryParaAutoEnable": pq.first_variable_value("queryParaAutoEnable"),
            "queryParaMaxTaskCount": pq.first_variable_value("queryParaMaxTaskCount"),
        }
        pq.alter_local("queryParaAutoEnable", "0")
        cls.baseline = pq.fetch(CFG_SQL)
        assert cls.baseline, "configuration data set is empty"
        pq.assert_golden("CFG-02-baseline", cls.baseline, True, sql=CFG_SQL)

    @classmethod
    def teardown_class(cls):
        for name, value in cls.saved.items():
            pq.restore_local(name, value)
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.NATIVE_DB}", queryTimes=1)

    def test_config_matrix(self):
        """Verify the parallel-query configuration matrix.

        Walk the shared data set through the queryParaAutoEnable transitions and the
        parallel hint and limit switches, and compare every result with the serial baseline.

        Since: v3.5.0.0
        """
        failures = []

        def check(step, fn):
            try:
                fn()
                tdLog.info("CFG %s ok", step)
            except Exception as exc:
                failures.append(f"{step}: {exc}")

        def defaults():
            assert pq.first_variable_value("queryParaMaxTaskCount") == "64"
            assert pq.first_variable_value("queryParaAutoEnable") == "0"

        def max_task_values():
            for value in ("8", "1", "1024"):
                pq.alter_local("queryParaMaxTaskCount", value)
                assert pq.first_variable_value("queryParaMaxTaskCount") == value
                rows = pq.fetch(CFG_SQL)
                pq.assert_results_equal(f"CFG-02-{value}", self.baseline, rows, False, sql=CFG_SQL)

        def invalid_max_task():
            for value in ("0", "1025", "-1"):
                tdSql.error(f"ALTER LOCAL 'queryParaMaxTaskCount' '{value}'")

        def auto_toggle():
            sql = (
                "SELECT COUNT(*), SUM(CAST(c2*1000 AS BIGINT)), MAX(id), MIN(val) "
                f"FROM pq_native.st WHERE ts >= {pq.BASE_TS} "
                f"AND ts < {pq.DATA_END_MS}"
            )
            pq.alter_local("queryParaAutoEnable", "0")
            serial_rows = pq.fetch(sql)
            serial_plan = pq.explain_verbose(sql)
            pq.assert_plan_expectation("CFG-05-serial", serial_plan, "serial")
            pq.assert_plan_golden("CFG-05-serial", serial_plan, sql=sql)

            pq.alter_local("queryParaAutoEnable", "1")
            auto_rows = pq.fetch(sql)
            pq.assert_results_equal("CFG-05-auto", serial_rows, auto_rows, False, sql=sql)
            auto_plan = pq.explain_verbose(sql)
            pq.assert_plan_expectation("CFG-05-auto", auto_plan, "parallel")
            pq.assert_plan_golden("CFG-05-auto", auto_plan, sql=sql)

        def small_task_cap():
            grouped_sql = (
                "SELECT c1, COUNT(*) FROM pq_native.st "
                f"WHERE ts >= {pq.BASE_TS} AND ts < {pq.DATA_END_MS} GROUP BY c1"
            )
            pq.alter_local("queryParaAutoEnable", "0")
            serial_grouped = pq.fetch(grouped_sql)
            pq.alter_local("queryParaMaxTaskCount", "8")
            pq.alter_local("queryParaAutoEnable", "1")
            grouped = pq.fetch(grouped_sql)
            pq.assert_results_equal("CFG-06-groups", serial_grouped, grouped,
                                    False, sql=grouped_sql)
            rows = pq.fetch(CFG_SQL)
            pq.assert_results_equal("CFG-06", self.baseline, rows, False, sql=CFG_SQL)
            assert pq.first_variable_value("queryParaMaxTaskCount") == "8"

        def server_config_visible():
            for name in ("queryResultMergeBytes", "queryResultCompress"):
                tdSql.query(f"SHOW DNODE 1 VARIABLES LIKE '{name}'", queryTimes=1)
                assert tdSql.queryRows >= 1, f"{name} missing"
                values = [str(cell) for row in tdSql.queryResult for cell in row]
                assert name in values or any(name in v for v in values), values

        def merge_preserves_groups():
            merge_sql = (
                "SELECT gid, COUNT(*) FROM pq_native.st "
                f"WHERE ts >= {pq.BASE_TS} AND ts < {pq.DATA_END_MS} "
                "GROUP BY gid"
            )
            tdSql.execute("ALTER DNODE 1 'queryResultMergeBytes' '0'", queryTimes=1)
            baseline_rows = pq.fetch(merge_sql)
            tdSql.execute("ALTER DNODE 1 'queryResultMergeBytes' '20971520'", queryTimes=1)
            try:
                actual_rows = pq.fetch(merge_sql)
                pq.assert_results_equal("CFG-09-merge-groups", baseline_rows,
                                        actual_rows, False, sql=merge_sql)
                actual = sorted((int(r[0]), int(r[1])) for r in actual_rows)
                assert actual == [(i, 256) for i in range(8)], actual
            finally:
                tdSql.execute("ALTER DNODE 1 'queryResultMergeBytes' '0'", queryTimes=1)

        def group_by_parallel():
            # Both grouping shapes run on the design's plan: the scan is
            # sharded, the sharder partitions by the group key, and the
            # aggregate consumes the key shards in parallel.  Plain columns
            # hash the raw rows before the aggregate; an expression key is
            # materialised by the partial aggregate and routed by its stable
            # group id.  There is no column-grouping shard cap.
            plain_sql = (
                "SELECT c1, COUNT(*) FROM pq_native.st "
                f"WHERE ts >= {pq.BASE_TS} AND ts < {pq.DATA_END_MS} GROUP BY c1"
            )
            expr_sql = (
                "SELECT c1 * 1000000 + id AS k, COUNT(*) FROM pq_native.st "
                f"WHERE ts >= {pq.BASE_TS} AND ts < {pq.DATA_END_MS} "
                "GROUP BY c1 * 1000000 + id"
            )
            pq.alter_local("queryParaAutoEnable", "0")
            serial_grouped = pq.fetch(plain_sql)
            serial_expr = pq.fetch(expr_sql)
            pq.alter_local("queryParaAutoEnable", "1")
            for label, sql, serial in (
                ("CFG-10-group", plain_sql, serial_grouped),
                ("CFG-10-expr", expr_sql, serial_expr),
            ):
                plan = pq.explain_verbose(sql)
                inputs = pq.executor_inputs(plan)
                assert any(inputs.get(k, 0) > 0 for k in
                           ("table", "group", "time", "duration", "file_set",
                            "exchange")), (
                    f"{label} produced no real input shard: {inputs}")
                pq.assert_plan_golden(label, plan, sql=sql)
                rows = pq.fetch(sql)
                pq.assert_results_equal(f"{label}-cap", serial, rows, False, sql=sql)

        def restore():
            pq.alter_local("queryParaAutoEnable", "0")
            pq.alter_local("queryParaMaxTaskCount", "64")
            assert pq.first_variable_value("queryParaAutoEnable") == "0"
            assert pq.first_variable_value("queryParaMaxTaskCount") == "64"

        check("defaults", defaults)
        check("max_task_values", max_task_values)
        check("invalid_max_task", invalid_max_task)
        check("auto_toggle", auto_toggle)
        check("small_task_cap", small_task_cap)
        check("server_config_visible", server_config_visible)
        check("merge_preserves_groups", merge_preserves_groups)
        check("group_by_parallel", group_by_parallel)
        check("restore", restore)

        assert not failures, "configuration matrix failed:\n" + "\n".join(failures)

# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.

from new_test_framework.utils import tdLog, tdSql


class TestNullSafeEqual:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_null_safe_equal(self):
        """NULL-safe equal operator <=>.

        1. Four NULL operand combinations
        2. Different data types and mixed types
        3. Usage in WHERE and JOIN ON conditions

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-09 Created for the NULL-safe equal operator.
        """
        tdSql.execute("create database if not exists db_nse")
        tdSql.execute("use db_nse")

        # 1. Constant NULL combinations.
        tdSql.query("select null <=> null")
        tdSql.checkData(0, 0, 1)
        tdSql.query("select null <=> 1")
        tdSql.checkData(0, 0, 0)
        tdSql.query("select 1 <=> null")
        tdSql.checkData(0, 0, 0)
        tdSql.query("select 1 <=> 1")
        tdSql.checkData(0, 0, 1)
        tdSql.query("select 1 <=> 2")
        tdSql.checkData(0, 0, 0)

        # 2. Column data with NULLs and different data types.
        tdSql.execute("create table t_nse (ts timestamp, c_int int, c_big bigint, c_dbl double, c_bin binary(20), c_ts timestamp, c_dec decimal(10,2), c_bool bool)")
        tdSql.execute("insert into t_nse values ('2026-01-01 00:00:00', 1, 1, 1.0, 'a', '2026-01-01 00:00:00', 1.00, true)")
        tdSql.execute("insert into t_nse values ('2026-01-01 00:00:01', null, null, null, null, null, null, null)")
        tdSql.execute("insert into t_nse values ('2026-01-01 00:00:02', 2, 2, 2.0, 'b', '2026-01-01 00:00:02', 2.00, false)")

        tdSql.query("select c_int <=> null from t_nse order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(1, 0, 1)
        tdSql.checkData(2, 0, 0)

        tdSql.query("select c_int <=> c_big from t_nse order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 1)
        tdSql.checkData(2, 0, 1)

        tdSql.query("select c_int <=> c_dbl from t_nse order by ts")
        tdSql.checkData(0, 0, 1)
        tdSql.query("select c_bin <=> 'a' from t_nse order by ts")
        tdSql.checkData(0, 0, 1)
        tdSql.query("select c_ts <=> '2026-01-01 00:00:00' from t_nse order by ts")
        tdSql.checkData(0, 0, 1)
        tdSql.query("select c_dec <=> 1.0 from t_nse order by ts")
        tdSql.checkData(0, 0, 1)
        tdSql.query("select c_bool <=> true from t_nse order by ts")
        tdSql.checkData(0, 0, 1)

        # 3. WHERE conditions.
        tdSql.query("select ts from t_nse where c_int <=> null")
        tdSql.checkRows(1)
        tdSql.query("select ts from t_nse where c_int = null")
        tdSql.checkRows(0)
        tdSql.query("select ts from t_nse where c_int <=> 1")
        tdSql.checkRows(1)
        tdSql.query("select ts from t_nse where c_int = 1")
        tdSql.checkRows(1)

        # 4. JOIN ON conditions: NULL matches NULL only with <=>.
        tdSql.execute("create table t_nse_r (ts timestamp, c_int int)")
        tdSql.execute("insert into t_nse_r values ('2026-01-01 00:00:01', null)")
        tdSql.execute("insert into t_nse_r values ('2026-01-01 00:00:00', 1)")
        tdSql.query("select a.ts from t_nse a join t_nse_r b on a.c_int <=> b.c_int order by a.ts")
        tdSql.checkRows(2)
        tdSql.query("select a.ts from t_nse a join t_nse_r b on a.c_int = b.c_int order by a.ts")
        tdSql.checkRows(1)

        # 5. Expression contexts.
        tdSql.query("select case when c_int <=> null then 1 else 0 end from t_nse order by ts")
        tdSql.checkData(1, 0, 1)
        # The projection is count(*), not the HAVING predicate, so the
        # returned value is 3 when "count(*) <=> 3" is true.
        tdSql.query("select count(*) from t_nse having count(*) <=> 3")
        tdSql.checkData(0, 0, 3)
        # A NULL constant compared with an aggregate column follows the
        # NULL-safe semantics: a single NULL operand produces 0.
        tdSql.query("select count(*) <=> null from t_nse")
        tdSql.checkData(0, 0, 0)
        tdSql.query("select count(*) <=> 3 from t_nse")
        tdSql.checkData(0, 0, 1)

        tdSql.execute("drop database db_nse")

# Copyright (c) 2022 TAOS Data, Inc. <jhtao@taosdata.com>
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

from new_test_framework.utils import tdLog, tdSql


class TestFunScaSubstrExprType:

    def setup_class(cls):
        cls.replicaVar = 1
        tdLog.debug(f"start to excute {__file__}")

    def test_fun_sca_substr_expr_type(self):
        """ Fun: substring()/substr() pos and len parameter with arithmetic expressions

        1. Arithmetic expressions (DOUBLE/DECIMAL result) are accepted for pos and len
        2. Computed len is truncated to integer and applied to VARCHAR/NCHAR
        3. FROM ... FOR ... syntax accepts computed pos/len
        4. NULL computed len returns NULL
        5. Invalid string len parameter is still rejected
        6. Out-of-range large negative positions return an empty string

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: None

        History:
            - 2026-12-23 Created for computed expression type validation of substr length
        """
        tdSql.execute("drop database if exists db_substr_expr")
        tdSql.execute("create database db_substr_expr")
        tdSql.execute("use db_substr_expr")

        # constant arithmetic expressions produce DOUBLE in TDengine
        cases = [
            ("select substring('abcdef', 1, 1+2)", "abc"),
            ("select substr('abcdef', 1, 2+2)", "abcd"),
            ("select substring('abcdef', 1+1, 2*1)", "bc"),
            ("select substring('abcdef', 1, length('ab')+1)", "abc"),
            ("select substring('abcdef', 1, 6/2)", "abc"),
            ("select substring('abcdef', 1, 2.9)", "ab"),
            ("select substring('abcdef' from 1 for 1+2)", "abc"),
            ("select substring('abcdef', 2-1, 3-1)", "ab"),
            ("select substring('abcdef', 1, cast(3 as decimal(10,0)))", "abc"),
            ("select substring('abcdef', 1, cast(2.9 as decimal(10,1)))", "ab"),
            ("select substring('abcdef', cast(2.9 as decimal(10,1)), 2)", "bc"),
            ("select substring('abcdef', 1, cast(2.9 as decimal(20,1)))", "ab"),
            ("select substring('abcdef', cast(2.9 as decimal(20,1)), 2)", "bc"),
            ("select substring('abcdef', cast(-1.9 as decimal(10,1)), 1)", "f"),
            ("select substring('abcdef', 1, cast(536870912 as double))", "abcdef"),
            ("select substring('北京涛思数据', 1, cast(536870912 as double))", "北京涛思数据"),
            ("select substring('北京涛思数据', 1, 1+1)", "北京"),
        ]
        for sql, exp in cases:
            tdSql.query(sql)
            tdSql.checkData(0, 0, exp)

        for sql in ("select substring('abcdef', 1, null+1)",
                    "select substring('abcdef', null+1, 2)",
                    "select substring('abcdef', 1, 2+null)"):
            tdSql.query(sql)
            tdSql.checkData(0, 0, None)

        # computed pos/len on table columns
        tdSql.execute("create table nt (ts timestamp, v varchar(20), n nchar(20), i int, d double)")
        tdSql.execute("insert into nt values (1700000000000, 'abcdef', '北京涛思', 2, 1.5) "
                      "(1700000001000, 'xyz', '数据', 0, 3.0) "
                      "(1700000002000, NULL, NULL, 2, 2.0)")

        tdSql.query("select substring(v, 1, i+1) from nt order by ts")
        tdSql.checkRows(3)
        for r, e in enumerate(["abc", "x", None]):
            tdSql.checkData(r, 0, e)

        tdSql.query("select substring(n, 1, i+1) from nt order by ts")
        for r, e in enumerate(["北京涛", "数", None]):
            tdSql.checkData(r, 0, e)

        tdSql.query("select substring(v, 1, d+1) from nt order by ts")
        for r, e in enumerate(["ab", "xyz", None]):
            tdSql.checkData(r, 0, e)

        # positions outside the int32 range must return an empty string rather
        # than clamping into a valid offset; matches MySQL pushdown behavior
        for sql in (
            "select substring('abcdef', cast(-2147483648 as bigint), 2)",
            "select substring('abcdef', cast(-2147483649 as bigint), 2)",
            "select substring('abcdef', cast(-4294967296 as bigint), 2)",
            "select substring('abcdef', cast(-9223372036854775807 as bigint), 2)",
            "select substring('abcdef', cast(-2147483648 as int), 2)",
            "select substring('abcdef', cast(-4294967296 as decimal(20,0)), 2)",
            "select substring('abcdef', cast(-4294967296 as double), 2)",
            "select substring('abcdef', cast(2147483648 as bigint), 2)",
            "select substring('北京涛思', cast(-4294967296 as bigint), 2)",
        ):
            tdSql.query(sql)
            tdSql.checkData(0, 0, "")

        # in-range negative positions keep counting from the end of the string
        tdSql.query("select substring('abcdef', cast(-1 as bigint), 1)")
        tdSql.checkData(0, 0, "f")
        tdSql.query("select substring('abcdef', cast(-6 as bigint), 2)")
        tdSql.checkData(0, 0, "ab")

        # invalid non-numeric len is still rejected
        for sql in ("select substring('abcdef', 1, '2')",
                    "select substring('abcdef', '1', 2)",
                    "select substring('abcdef', 1, true)"):
            tdSql.error(sql)

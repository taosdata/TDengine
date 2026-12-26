# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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


class TestUnaryNotOperator:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdSql.prepare("db_unary_not", drop=True)
        tdSql.execute("use db_unary_not;")
        tdSql.execute("create table tb_not (ts timestamp, b bool, v int, w int);")
        tdSql.execute("insert into tb_not values ('2026-01-01 00:00:00', null, null, 1);")
        tdSql.execute("insert into tb_not values ('2026-01-01 00:00:01', false, 0, 1);")
        tdSql.execute("insert into tb_not values ('2026-01-01 00:00:02', true, 7, 0);")
        tdSql.execute("insert into tb_not values ('2026-01-01 00:00:03', false, 0, 0);")

    def test_unary_not_constants_and_null(self):
        """Unary NOT constants, double NOT and NULL propagation.

        Check that `!` returns 1 for zero and 0 for nonzero constants, that `!!`
        normalizes to 0 or 1, and that NULL stays NULL.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select !0, !1, !NULL, !!0, !!1, !!NULL from tb_not limit 1;")
        tdSql.checkRows(1)
        expected = (1, 0, None, 0, 1, None)
        for col, value in enumerate(expected):
            tdSql.checkData(0, col, value)

    def test_unary_not_column_and_double(self):
        """Unary NOT on BOOL/INT columns, including NULL rows.

        Check `!` and `!!` on BOOL and INT columns over rows holding zero, nonzero
        and NULL values.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select !b, !!b, !v, !!v from tb_not order by ts;")
        tdSql.checkRows(4)
        expected = [
            (None, None, None, None),
            (1, 0, 1, 0),
            (0, 1, 0, 1),
            (1, 0, 1, 0),
        ]
        for row, values in enumerate(expected):
            for col, value in enumerate(values):
                tdSql.checkData(row, col, value)

    def test_unary_not_mixed_bang_ne(self):
        """`!` must not be merged into `!=`; verify mixed expressions.

        Check that expressions using both `!` and `!=` parse as separate operators
        and return the expected result for each row.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select !v != w, v != !w, !(v != w) from tb_not order by ts;")
        tdSql.checkRows(4)
        expected = [
            (None, None, None),
            (0, 0, 0),
            (0, 1, 0),
            (1, 1, 1),
        ]
        for row, values in enumerate(expected):
            for col, value in enumerate(values):
                tdSql.checkData(row, col, value)

    def test_unary_not_precedence(self):
        """`!` has unary-minus precedence; keyword NOT has lower precedence.

        Check that `!` binds tighter than comparison and arithmetic operators, while
        keyword NOT applies to the whole comparison.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query(
            "select !2 = 1, NOT 2 = 1, !1+1, !(1+1), !2 != 1, NOT 2 != 1 "
            "from tb_not limit 1;"
        )
        tdSql.checkRows(1)
        expected = (0, 1, 1, 0, 1, 0)
        for col, value in enumerate(expected):
            tdSql.checkData(0, col, value)

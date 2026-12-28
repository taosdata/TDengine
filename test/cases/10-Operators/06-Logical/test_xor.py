# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

from new_test_framework.utils import tdLog, tdSql


class TestXor:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdSql.prepare("db_xor", drop=True, vgroups=1)
        tdSql.execute("use db_xor")
        tdSql.execute("create table t_xor (ts timestamp, c1 int, c2 int, c3 int)")
        tdSql.execute(
            "insert into t_xor values "
            "('2026-01-01 00:00:00', 1, 0, 1) "
            "('2026-01-01 00:00:01', 1, 1, 1) "
            "('2026-01-01 00:00:02', 0, 0, 0) "
            "('2026-01-01 00:00:03', NULL, 1, 0)"
        )

    def test_01_truth_table(self):
        """Verify the XOR truth table for boolean operands.

        1. Check all four combinations of 0 and 1.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select 0 XOR 0, 0 XOR 1, 1 XOR 0, 1 XOR 1")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(0, 3, 0)

    def test_02_null_operand(self):
        """Verify that any NULL operand makes the XOR result NULL.

        1. Check NULL on the left, on the right, and on both sides.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select 1 XOR NULL, NULL XOR 1, NULL XOR NULL, 0 XOR NULL")
        tdSql.checkRows(1)
        for col in range(4):
            tdSql.checkData(0, col, None)

    def test_03_chain_parity(self):
        """Verify parity evaluation for chained XOR operators.

        1. Check three- and four-operand chains with odd and even true counts.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select 1 XOR 1 XOR 1, 1 XOR 1 XOR 0, 1 XOR 0 XOR 1 XOR 0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 0)
        tdSql.checkData(0, 2, 0)

    def test_04_null_in_chain(self):
        """Verify NULL propagation from any position of an XOR chain.

        1. Check NULL in the middle, at the end, and as the first operand.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select 1 XOR NULL XOR 1, 1 XOR 1 XOR NULL, NULL XOR NULL XOR 0")
        tdSql.checkRows(1)
        for col in range(3):
            tdSql.checkData(0, col, None)

    def test_05_numeric_operands(self):
        """Verify that non-NULL numeric operands follow nonzero-is-TRUE.

        1. Check literals such as 2 XOR 3 and 0 XOR 7.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select 2 XOR 3, 2 XOR 0, 0 XOR 7")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(0, 2, 1)

    def test_06_precedence_with_and(self):
        """Verify that AND binds tighter than XOR.

        1. Compare an unparenthesized expression with its explicit form.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select 0 AND 1 XOR 1")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.query("select 0 AND (1 XOR 1)")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)

    def test_07_precedence_with_or(self):
        """Verify that XOR binds tighter than OR.

        1. Compare an unparenthesized expression with its explicit form.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select 1 XOR 1 OR 1")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.query("select 1 XOR (1 OR 1)")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)

    def test_08_mixed_precedence(self):
        """Verify mixed AND/XOR/OR precedence and parentheses.

        1. Check that AND > XOR > OR and parentheses override the order.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select 1 AND 1 XOR 0 OR 0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.query("select 1 AND 1 XOR (0 OR 0)")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)

    def test_09_column_operands(self):
        """Verify XOR with integer columns, including NULL values.

        1. Check true, false, and NULL results from column operands.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select c1 XOR c2 from t_xor where ts = '2026-01-01 00:00:00'")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.query("select c1 XOR c2 from t_xor where ts = '2026-01-01 00:00:01'")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)
        tdSql.query("select c1 XOR c2 from t_xor where ts = '2026-01-01 00:00:03'")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, None)

    def test_10_where_and_having(self):
        """Verify XOR in WHERE and HAVING clauses.

        1. Check row filtering with NULL excluded and aggregate conditions.

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None
        """
        tdSql.query("select ts from t_xor where c1 XOR c2")
        tdSql.checkRows(1)
        tdSql.query("select count(*) from t_xor group by c3 having count(*) XOR 1")
        tdSql.checkRows(0)
        tdSql.query("select count(*) from t_xor group by c3 having count(*) XOR 0")
        tdSql.checkRows(2)

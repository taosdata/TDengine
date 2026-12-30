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


class TestNotOperator:
    """Test NOT expr logical negation in arbitrary expression positions."""

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_not_operator(self):
        """test NOT expr logical negation in arbitrary expression positions

        Description:
            Verify NOT expr supports three-valued logic, MySQL-style numeric
            string parsing, nested NOT, operator precedence and arbitrary
            expression positions (SELECT/WHERE/function arguments/arithmetic).

        Catalog:
            - Operator

        Since: v3.5.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-08 AI
        """
        tdSql.execute("DROP DATABASE IF EXISTS db_not_operator")
        tdSql.execute("CREATE DATABASE db_not_operator")
        tdSql.execute("USE db_not_operator")

        tdSql.execute(
            "CREATE TABLE t (ts TIMESTAMP, cint INT, cfloat FLOAT, "
            "cstr VARCHAR(20), cnchar NCHAR(20))"
        )
        tdSql.execute(
            "INSERT INTO t VALUES "
            "('2026-01-01 00:00:00', 0, 0.0, '0', '0') "
            "('2026-01-01 00:00:01', 10, 2.5, '1', '1') "
            "('2026-01-01 00:00:02', -5, -1.0, 'abc', 'abc') "
            "('2026-01-01 00:00:03', NULL, NULL, NULL, NULL) "
            "('2026-01-01 00:00:04', 1, 1.0, '2', '2')"
        )

        # --- three-valued logic and numeric literals ---
        tdSql.query("SELECT NOT 0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.query("SELECT NOT 10")
        tdSql.checkData(0, 0, 0)
        tdSql.query("SELECT NOT -5")
        tdSql.checkData(0, 0, 0)
        tdSql.query("SELECT NOT NULL")
        tdSql.checkData(0, 0, None)

        tdSql.query("SELECT ts, NOT cint FROM t ORDER BY ts")
        tdSql.checkRows(5)
        tdSql.checkData(0, 1, 1)   # cint=0 -> 1
        tdSql.checkData(1, 1, 0)   # cint=10 -> 0
        tdSql.checkData(2, 1, 0)   # cint=-5 -> 0
        tdSql.checkData(3, 1, None)  # NULL -> NULL
        tdSql.checkData(4, 1, 0)   # cint=1 -> 0

        # --- string truthiness (MySQL numeric parsing) ---
        tdSql.query("SELECT NOT '0'")
        tdSql.checkData(0, 0, 1)
        tdSql.query("SELECT NOT 'abc'")
        tdSql.checkData(0, 0, 1)
        tdSql.query("SELECT NOT ''")
        tdSql.checkData(0, 0, 1)
        tdSql.query("SELECT NOT '1'")
        tdSql.checkData(0, 0, 0)
        tdSql.query("SELECT NOT '2'")
        tdSql.checkData(0, 0, 0)
        tdSql.query("SELECT NOT '-1'")
        tdSql.checkData(0, 0, 0)

        tdSql.query("SELECT ts, NOT cstr, NOT cnchar FROM t ORDER BY ts")
        tdSql.checkRows(5)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(1, 1, 0)
        tdSql.checkData(1, 2, 0)
        tdSql.checkData(2, 1, 1)   # 'abc' -> 1
        tdSql.checkData(2, 2, 1)
        tdSql.checkData(3, 1, None)
        tdSql.checkData(3, 2, None)
        tdSql.checkData(4, 1, 0)   # '2' -> 0
        tdSql.checkData(4, 2, 0)

        # --- nested NOT ---
        tdSql.query("SELECT NOT NOT 1")
        tdSql.checkData(0, 0, 1)
        tdSql.query("SELECT NOT NOT 0")
        tdSql.checkData(0, 0, 0)
        tdSql.query("SELECT NOT NOT NULL")
        tdSql.checkData(0, 0, None)
        tdSql.query("SELECT ts, NOT (NOT cint) FROM t ORDER BY ts")
        tdSql.checkRows(5)
        tdSql.checkData(0, 1, 0)
        tdSql.checkData(1, 1, 1)
        tdSql.checkData(3, 1, None)

        # --- precedence ---
        tdSql.query("SELECT NOT 1+1")
        tdSql.checkData(0, 0, 0)   # NOT (1+1) = NOT 2 = 0
        tdSql.query("SELECT NOT (1+1)")
        tdSql.checkData(0, 0, 0)
        tdSql.query("SELECT NOT 1 > 0")
        tdSql.checkData(0, 0, 0)   # NOT (1>0) = 0
        tdSql.query("SELECT NOT (0 = 1) AND 1 = 1")
        tdSql.checkData(0, 0, 1)   # (NOT (0=1)) AND (1=1) = 1
        tdSql.query("SELECT NOT 1 = 1 AND 1 = 1")
        tdSql.checkData(0, 0, 0)   # (NOT (1=1)) AND (1=1) = 0

        # --- arbitrary positions ---
        tdSql.query("SELECT cint FROM t WHERE NOT cint")
        tdSql.checkRows(1)  # only cint=0 -> NOT 0 = 1 (NULL excluded)
        tdSql.checkData(0, 0, 0)
        tdSql.query("SELECT CAST(NOT cint AS INT) FROM t ORDER BY ts")
        tdSql.checkRows(5)  # function argument
        tdSql.query("SELECT cint + NOT cstr FROM t ORDER BY ts")
        tdSql.checkRows(5)  # arithmetic operand

        # --- predicate NOT compatibility ---
        tdSql.query("SELECT ts, NOT (cint > 1) FROM t ORDER BY ts")
        tdSql.checkRows(5)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 1, 0)
        tdSql.execute("CREATE TABLE t2 (ts TIMESTAMP, v INT)")
        tdSql.query("SELECT NOT EXISTS (SELECT 1 FROM t2)")
        tdSql.checkData(0, 0, 1)
        tdSql.query("SELECT ts, NOT (cint IS NULL) FROM t ORDER BY ts")
        tdSql.checkRows(5)
        tdSql.checkData(3, 1, 0)

        tdSql.execute("DROP DATABASE db_not_operator")

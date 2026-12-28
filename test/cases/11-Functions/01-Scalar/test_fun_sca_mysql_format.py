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


class TestFunMysqlFormat:

    def setup_class(cls):
        cls.replicaVar = 1
        tdLog.debug(f"start to excute {__file__}")

    def test_fun_sca_mysql_format(self):
        """ Fun: format()

        1. MySQL reference results: rounding, zero-padding, D = 0
        2. NULL arguments: X NULL, D NULL, locale NULL
        3. D boundaries: negative, non-integer, above 30
        4. Negative numbers, negative zero and large integers
        5. DECIMAL exact rounding
        6. Locales: default, en_US, de_DE, unknown locale error
        7. Column, super table, WHERE/ORDER BY usage
        8. Invalid parameter count and types

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: None

        History:
            - 2026-12-03 Created for MySQL FORMAT compatibility
        """
        tdSql.execute("drop database if exists db_format")
        tdSql.execute("create database db_format")
        tdSql.execute("use db_format")

        # Constants. Reference values are MySQL FORMAT results.
        cases = [
            ("12332.123456", "4", None, "12,332.1235"),
            ("12332.1", "4", None, "12,332.1000"),
            ("12332.2", "0", None, "12,332"),
            ("12332.2", "2", "'de_DE'", "12.332,20"),
            ("12332.2", "2", "'en_US'", "12,332.20"),
            ("-12332.2", "2", None, "-12,332.20"),
            ("12332.2", "-1", None, "12,332"),
            ("1000000", "0", None, "1,000,000"),
            # Carry from the fraction into the integer part.
            ("999.9", "0", None, "1,000"),
            ("9.999", "2", None, "10.00"),
            # A value that rounds to zero keeps no sign.
            ("-0.001", "2", None, "0.00"),
        ]
        for x, d, locale, exp in cases:
            sql = f"select format({x}, {d})" if locale is None \
                else f"select format({x}, {d}, {locale})"
            tdSql.query(sql)
            tdSql.checkData(0, 0, exp)

        # D is rounded half away from zero, and capped at 30. The cap makes
        # D = 31 identical to D = 30, so the two strings compare equal.
        tdSql.query("select format(1.5, 0.5)")
        tdSql.checkData(0, 0, "1.5")
        tdSql.query("select format(1, 31), format(1, 30)")
        tdSql.checkData(0, 0, tdSql.queryResult[0][1])

        # NULL in any argument makes the whole result NULL.
        for sql in ("select format(NULL, 2)", "select format(1, NULL)",
                    "select format(1, 2, NULL)"):
            tdSql.query(sql)
            tdSql.checkData(0, 0, None)

        # Constant unknown locale is rejected at translate time.
        tdSql.error("select format(1, 2, 'fr_FR')")
        tdSql.error("select format(1)")
        tdSql.error("select format(1, 2, 'en_US', 1)")
        tdSql.error("select format('abc', 2)")

        # Non-integer D and a column value.
        tdSql.execute("create table t1 (ts timestamp, v double)")
        tdSql.execute("insert into t1 values (1750046400000, 12332.123456)")
        tdSql.query("select format(v, 4) from t1")
        tdSql.checkData(0, 0, "12,332.1235")

        # DECIMAL stays on the exact text path, not double.
        tdSql.execute("create table t2 (ts timestamp, v decimal(38, 10))")
        tdSql.execute("insert into t2 values (1750046400000, 12332.1234567890)")
        tdSql.query("select format(v, 4) from t2")
        tdSql.checkData(0, 0, "12,332.1235")

        # Super table: tag filter plus ORDER BY on the formatted text.
        tdSql.execute("create stable st (ts timestamp, v double) tags (g int)")
        tdSql.execute("create table ct1 using st tags (1)")
        tdSql.execute("create table ct2 using st tags (2)")
        tdSql.execute("insert into ct1 values (1750046400000, 1000.5) "
                      "(1750046401000, 2000.5)")
        tdSql.execute("insert into ct2 values (1750046400000, 3000.5)")
        tdSql.query("select format(v, 1) from st where g = 1 order by v")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, "1,000.5")
        tdSql.checkData(1, 0, "2,000.5")

        print("format ......................... [ passed ]")

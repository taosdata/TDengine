# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

from new_test_framework.utils import tdLog, tdSql, etool


class TestScalarLog2:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def do_constants(self):
        for value, expected in [("NULL", None), ("0", None), ("-1", None),
                                ("-0.5", None), ("1", 0), ("2", 1),
                                ("1024", 10), ("0.5", -1)]:
            tdSql.query(f"select log2({value}), log({value}, 2)")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, expected)
            tdSql.checkData(0, 1, expected)
        for value in ["9223372036854775807", "18446744073709551615", "1e100"]:
            tdSql.query(f"select log2({value}) - log({value}, 2)")
            tdSql.checkData(0, 0, 0)
        # C log2() returns exact integers for powers of two, as MySQL does.
        # log(value)/log(2) would return 29.000000000000004 for 2^29.
        for value, expected in [("536870912", 29), ("2147483648", 31), ("549755813888", 39)]:
            tdSql.query(f"select log2({value})")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, expected)
        for expression in ["log2()", "log2(1, 2)", "log2('abc')"]:
            tdSql.error(f"select {expression}")
        print("log2 constants ..................... [ passed ]")

    def do_columns(self):
        tdSql.execute("create database log2_test keep 36500")
        tdSql.execute("use log2_test")
        tdSql.execute("create stable st (ts timestamp, i bigint, u bigint unsigned, f double) tags (t int)")
        tdSql.execute("create table ct using st tags (1)")
        tdSql.execute("create table nt (ts timestamp, i bigint, u bigint unsigned, f double)")
        tdSql.execute("create table empty_t (ts timestamp, i int)")
        base_ts = 1750046400000  # Fixed epoch milliseconds within the database retention period.
        for table in ["ct", "nt"]:
            tdSql.execute(f"insert into {table} values ({base_ts}, NULL, NULL, NULL) ({base_ts + 1}, 0, 0, 0) ({base_ts + 2}, -1, 1, -0.5) ({base_ts + 3}, 1, 2, 0.5) ({base_ts + 4}, 1024, 18446744073709551615, 1e100)")
        tdSql.query("select log2(i) from empty_t")
        tdSql.checkRows(0)
        for table in ["nt", "ct", "st"]:
            for col in ["i", "u", "f", "i + 1"]:
                tdSql.query(f"select log2({col}), log({col}, 2) from {table} order by ts")
                tdSql.checkRows(5)
                for row in range(5):
                    tdSql.checkData(row, 0, tdSql.queryResult[row][1])
            tdSql.query(f"select log2(i) from {table} order by ts")
            for row, expected in enumerate([None, None, None, 0, 10]):
                tdSql.checkData(row, 0, expected)
            tdSql.query(f"select log2(i) from {table} limit 1")
            assert tdSql.cursor.description[0][1] == 7  # DOUBLE type code
        print("log2 columns ....................... [ passed ]")

    def test_scalar_log2(self):
        """Scalar: LOG2

        Check constant and column evaluation, types, invalid arguments, exact powers of two and LOG equivalence.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-22 TDengine Add LOG2 coverage
        """
        self.do_constants()
        self.do_columns()

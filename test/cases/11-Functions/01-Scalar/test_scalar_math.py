# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

import math

from new_test_framework.utils import tdLog, tdSql, tdStream, sc, clusterComCheck


class TestMath:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_math(self):
        """Scalar: Math

        Test mathematical functions, including abs, log, pow, sqrt, sin, cos, tan, asin, acos, atan, ceil, floor, round.

        Catalog:
            - Function:Sclar

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-5-9 Simon Guan Migrated from tsim/query/scalarFunction.sim

        """

        vgroups = 4
        dbNamme = "d0"

        tdLog.info(f"=============== create database {dbNamme} vgroups {vgroups}")
        tdSql.execute(f"create database {dbNamme} vgroups {vgroups}")
        tdSql.query(f"select * from information_schema.ins_databases")

        tdSql.execute(f"use {dbNamme}")

        tdLog.info(f"=============== create super table")
        tdSql.execute(
            f"create table stb (ts timestamp, c1 int, c2 float, c3 double) tags (t1 int)"
        )

        tdLog.info(f"=============== create child table")
        tbPrefix = "ct"
        tbNum = 100

        i = 0
        while i < tbNum:
            tb = tbPrefix + str(i)
            tdSql.execute(f"create table {tb} using stb tags( {i} )")
            i = i + 1

        tdLog.info(f"=============== create normal table")
        tdSql.execute(f"create table ntb (ts timestamp, c1 int, c2 float, c3 double)")

        tdSql.query(f"show tables")
        tdSql.checkRows(101)

        tdLog.info(f"=============== insert data")
        rowNum = 20
        tstart = 1640966400000  # 2022-01-01 00:00:"00+000"

        i = 0
        while i < tbNum:
            tb = tbPrefix + str(i)

            x = 0
            c1 = 0
            while x < rowNum:
                c2 = 0 - c1
                c3 = c1 + 100

                tdSql.execute(
                    f"insert into {tb} values ({tstart} , {c1} , {c2} , {c3} )"
                )
                tdSql.execute(
                    f"insert into ntb values ({tstart} , {c1} , {c2} , {c3} )"
                )
                tstart = tstart + 1
                c1 = c1 + 5
                x = x + 1

            i = i + 1
            tstart = 1640966400000

        totalRows = rowNum * tbNum
        tdLog.info(f"====> totalRows of stb: {totalRows}")

        self.query()

        tdLog.info(f"=============== stop and restart taosd")
        sc.dnodeStop(1)
        sc.dnodeStart(1)
        clusterComCheck.checkDnodes(1)

        self.query()

    def query(self):
        rowNum = 20
        tbNum = 100
        totalRows = rowNum * tbNum

        tdLog.info(f"====> abs")
        tdSql.query(f"select c1, abs(c1), c2, abs(c2), c3, abs(c3) from ct1")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> select c1, abs(c1), c2, abs(c2), c3, abs(c3) from stb")
        tdSql.query(f"select c1, abs(c1), c2, abs(c2), c3, abs(c3) from stb")
        tdSql.checkRows(totalRows)

        tdLog.info(f"====> select c1, abs(c1), c2, abs(c2), c3, abs(c3) from ntb")
        tdSql.query(f"select c1, abs(c1), c2, abs(c2), c3, abs(c3) from ntb")
        tdLog.info(f"====> rows = {tdSql.getRows()}) and rowNum = {rowNum} for ntb")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> log")
        tdSql.query(
            f"select c1, log(c1, 10), c2, log(c2, 10), c3, log(c3, 10) from ct1"
        )
        tdSql.checkRows(rowNum)

        tdLog.info(
            f"====> select c1, log(c1, 10), c2, log(c2, 10), c3, log(c3, 10) from stb"
        )
        tdSql.query(
            f"select c1, log(c1, 10), c2, log(c2, 10), c3, log(c3, 10) from stb"
        )
        tdSql.checkRows(totalRows)

        tdLog.info(
            f"====> select c1, log(c1, 10), c2, log(c2, 10), c3, log(c3, 10) from ntb"
        )
        tdSql.query(
            f"select c1, log(c1, 10), c2, log(c2, 10), c3, log(c3, 10) from ntb"
        )
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> pow")
        tdSql.query(f"select c1, pow(c1, 2), c2, pow(c2, 2), c3, pow(c3, 2) from ct1")
        tdSql.checkRows(rowNum)

        tdLog.info(
            f"====> select c1, pow(c1, 2), c2, pow(c2, 2), c3, pow(c3, 2) from stb"
        )
        tdSql.query(f"select c1, pow(c1, 2), c2, pow(c2, 2), c3, pow(c3, 2) from stb")
        tdSql.checkRows(totalRows)

        tdLog.info(
            f"====> select c1, pow(c1, 2), c2, pow(c2, 2), c3, pow(c3, 2) from ntb"
        )
        tdSql.query(f"select c1, pow(c1, 2), c2, pow(c2, 2), c3, pow(c3, 2) from ntb")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> sqrt")
        tdSql.query(f"select c1, sqrt(c1), c2, sqrt(c2), c3, sqrt(c3) from ct1")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> select c1, sqrt(c1), c2, sqrt(c2), c3, sqrt(c3) from stb")
        tdSql.query(f"select c1, sqrt(c1), c2, sqrt(c2), c3, sqrt(c3) from stb")
        tdSql.checkRows(totalRows)

        tdLog.info(f"====> select c1, sqrt(c1), c2, sqrt(c2), c3, sqrt(c3) from ntb")
        tdSql.query(f"select c1, sqrt(c1), c2, sqrt(c2), c3, sqrt(c3) from ntb")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> sin")
        tdSql.query(f"select c1, sin(c1), sin(c1) * 3.14159265 / 180 from ct1")
        tdSql.query(f"select c1, sin(c1), c2, sin(c2), c3, sin(c3) from ct1")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> select c1, sin(c1), c2, sin(c2), c3, sin(c3) from stb")
        tdSql.query(f"select c1, sin(c1), c2, sin(c2), c3, sin(c3) from stb")
        tdSql.checkRows(totalRows)

        tdLog.info(f"====> select c1, sin(c1), c2, sin(c2), c3, sin(c3) from ntb")
        tdSql.query(f"select c1, sin(c1), c2, sin(c2), c3, sin(c3) from ntb")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> cos")
        tdSql.query(f"select c1, cos(c1), c2, cos(c2), c3, cos(c3) from ct1")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> select c1, cos(c1), c2, cos(c2), c3, cos(c3) from stb")
        tdSql.query(f"select c1, cos(c1), c2, cos(c2), c3, cos(c3) from stb")
        tdSql.checkRows(totalRows)

        tdLog.info(f"====> select c1, cos(c1), c2, cos(c2), c3, cos(c3) from ntb")
        tdSql.query(f"select c1, cos(c1), c2, cos(c2), c3, cos(c3) from ntb")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> tan")
        tdSql.query(f"select c1, tan(c1), c2, tan(c2), c3, tan(c3) from ct1")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> select c1, tan(c1), c2, tan(c2), c3, tan(c3) from stb")
        tdSql.query(f"select c1, tan(c1), c2, tan(c2), c3, tan(c3) from stb")
        tdSql.checkRows(totalRows)

        tdLog.info(f"====> select c1, tan(c1), c2, tan(c2), c3, tan(c3) from ntb")
        tdSql.query(f"select c1, tan(c1), c2, tan(c2), c3, tan(c3) from ntb")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> asin")
        tdSql.query(f"select c1, asin(c1), c2, asin(c2), c3, asin(c3) from ct1")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> select c1, asin(c1), c2, asin(c2), c3, asin(c3) from stb")
        tdSql.query(f"select c1, asin(c1), c2, asin(c2), c3, asin(c3) from stb")
        tdSql.checkRows(totalRows)

        tdLog.info(f"====> select c1, asin(c1), c2, asin(c2), c3, asin(c3) from ntb")
        tdSql.query(f"select c1, asin(c1), c2, asin(c2), c3, asin(c3) from ntb")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> acos")
        tdSql.query(f"select c1, acos(c1), c2, acos(c2), c3, acos(c3) from ct1")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> select c1, acos(c1), c2, acos(c2), c3, acos(c3) from stb")
        tdSql.query(f"select c1, acos(c1), c2, acos(c2), c3, acos(c3) from stb")
        tdSql.checkRows(totalRows)

        tdLog.info(f"====> select c1, acos(c1), c2, acos(c2), c3, acos(c3) from ntb")
        tdSql.query(f"select c1, acos(c1), c2, acos(c2), c3, acos(c3) from ntb")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> atan")
        tdSql.query(f"select c1, atan(c1), c2, atan(c2), c3, atan(c3) from ct1")
        tdLog.info(f"====> select c1, atan(c1), c2, atan(c2), c3, atan(c3) from ct1")
        tdLog.info(f"====> rows: {tdSql.getRows()})")

        tdSql.checkRows(rowNum)

        tdLog.info(f"====> select c1, atan(c1), c2, atan(c2), c3, atan(c3) from stb")
        tdSql.query(f"select c1, atan(c1), c2, atan(c2), c3, atan(c3) from stb")
        tdSql.checkRows(totalRows)

        tdLog.info(f"====> select c1, atan(c1), c2, atan(c2), c3, atan(c3) from ntb")
        tdSql.query(f"select c1, atan(c1), c2, atan(c2), c3, atan(c3) from ntb")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> ceil")
        tdSql.query(f"select c1, ceil(c1), c2, ceil(c2), c3, ceil(c3) from ct1")
        tdLog.info(f"====> select c1, ceil(c1), c2, ceil(c2), c3, ceil(c3) from ct1")
        tdLog.info(f"====> rows: {tdSql.getRows()})")

        tdSql.checkRows(rowNum)

        tdLog.info(f"====> select c1, ceil(c1), c2, ceil(c2), c3, ceil(c3) from stb")
        tdSql.query(f"select c1, ceil(c1), c2, ceil(c2), c3, ceil(c3) from stb")
        tdSql.checkRows(totalRows)

        tdLog.info(f"====> select c1, ceil(c1), c2, ceil(c2), c3, ceil(c3) from ntb")
        tdSql.query(f"select c1, ceil(c1), c2, ceil(c2), c3, ceil(c3) from ntb")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> floor")
        tdSql.query(f"select c1, floor(c1), c2, floor(c2), c3, floor(c3) from ct1")
        tdLog.info(f"====> select c1, floor(c1), c2, floor(c2), c3, floor(c3) from ct1")
        tdLog.info(f"====> rows: {tdSql.getRows()})")

        tdSql.checkRows(rowNum)

        tdLog.info(f"====> select c1, floor(c1), c2, floor(c2), c3, floor(c3) from stb")
        tdSql.query(f"select c1, floor(c1), c2, floor(c2), c3, floor(c3) from stb")
        tdSql.checkRows(totalRows)

        tdLog.info(f"====> select c1, floor(c1), c2, floor(c2), c3, floor(c3) from ntb")
        tdSql.query(f"select c1, floor(c1), c2, floor(c2), c3, floor(c3) from ntb")
        tdSql.checkRows(rowNum)

        tdLog.info(f"====> round")
        tdSql.query(f"select c1, round(c1), c2, round(c2), c3, round(c3) from ct1")
        tdLog.info(f"====> select c1, round(c1), c2, round(c2), c3, round(c3) from ct1")
        tdLog.info(f"====> rows: {tdSql.getRows()})")

        tdSql.checkRows(rowNum)

        tdLog.info(f"====> select c1, round(c1), c2, round(c2), c3, round(c3) from stb")
        tdSql.query(f"select c1, round(c1), c2, round(c2), c3, round(c3) from stb")
        tdSql.checkRows(totalRows)

        tdLog.info(f"====> select c1, round(c1), c2, round(c2), c3, round(c3) from ntb")
        tdSql.query(f"select c1, round(c1), c2, round(c2), c3, round(c3) from ntb")
        tdSql.checkRows(rowNum)

    def test_log10(self):
        """Verify LOG10 constants, mixed columns, types, and invalid arguments.

        Check boundary values and compare positive results with LOG(X, 10).

        Catalog:
            - Functions:Scalar

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None
        """
        for value, expected in [("NULL", None), ("0", None), ("-1", None),
                                ("-0.5", None), ("1", 0), ("0.1", -1),
                                ("10", 1), ("100", 2), ("1e100", 100)]:
            result = tdSql.getResult(f"select log10({value})")[0][0]
            if expected is None:
                assert result is None
            else:
                assert math.isclose(result, expected, rel_tol=1e-12, abs_tol=1e-12)
                reference = tdSql.getResult(f"select log({value}, 10)")[0][0]
                assert math.isclose(result, reference, rel_tol=1e-12, abs_tol=1e-12)

        # LOG10() must use the C library log10(): powers of ten return exact
        # integers. log(v)/log(10) yields 2.9999999999999996 for 1000, which a
        # 1e-12 tolerance does not catch but MySQL's LOG10() never returns.
        for value, expected in (("1000", 3.0), ("1e15", 15.0), ("0.001", -3.0)):
            result = tdSql.getResult(f"select log10({value})")[0][0]
            assert result == expected, f"log10({value}) = {result!r}, expected {expected!r}"

        tdSql.execute("drop database if exists log10_test")
        tdSql.execute("create database log10_test keep 36500")
        tdSql.execute("create table log10_test.t (ts timestamp, i int, f float, d double)")
        base_ts = 1750046400000  # Fixed epoch milliseconds within the retention period.
        tdSql.execute(f"insert into log10_test.t values ({base_ts}, NULL, NULL, NULL) "
                      f"({base_ts + 1}, -1, -0.5, -1) ({base_ts + 2}, 0, 0, 0) "
                      f"({base_ts + 3}, 1, 1, 1) ({base_ts + 4}, 100, 100, 1e100)")
        for column in ("i", "f", "d"):
            rows = tdSql.getResult(f"select log10({column}), log({column}, 10) from log10_test.t order by ts")
            assert len(rows) == 5
            for actual, reference in rows:
                if reference is None:
                    assert actual is None
                else:
                    assert math.isclose(actual, reference, rel_tol=1e-12, abs_tol=1e-12)
            assert all(row[0] is None for row in rows[:3])
            assert rows[3][0] == 0
        tdSql.query("select log10(i) from log10_test.t")
        assert tdSql.checkDataType(0, 0, "DOUBLE")
        for sql in ("select log10()", "select log10(1, 10)", "select log10('abc')"):
            tdSql.error(sql)

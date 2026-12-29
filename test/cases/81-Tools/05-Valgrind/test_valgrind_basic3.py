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

import time
from new_test_framework.utils import tdLog, tdSql, sc, clusterComCheck


class TestValgrindBasic3:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_valgrind_basic3(self):
        """valgrind basic 3

        1. -

        Catalog:
            - Others:Valgrind

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-5-5 Simon Guan Migrated from tsim/valgrind/basic3.sim

        """

        tdLog.info(
            f"=============== step1: create drop select * from information_schema.ins_dnodes"
        )
        clusterComCheck.checkDnodes(1)

        tbPrefix = "tb"
        tbNum = 5
        rowNum = 10

        tdLog.info(f"=============== step2: prepare data")
        tdSql.execute(f"create database db vgroups 2")
        tdSql.execute(f"use db")
        tdSql.execute(
            f"create table if not exists stb (ts timestamp, tbcol int, tbcol2 float, tbcol3 double, tbcol4 binary(30), tbcol5 binary(30)) tags (tgcol int unsigned)"
        )

        i = 0
        while i < tbNum:
            tb = tbPrefix + str(i)
            tdSql.execute(f"create table {tb} using stb tags( {i} )")
            x = 0
            while x < rowNum:
                cc = x * 60000
                ms = 1601481600000 + cc
                tdSql.execute(
                    f'insert into {tb} values ({ms} , {x} , {x} , {x} , "abcd1234=-+*" , "123456 0" )'
                )
                x = x + 1

            cc = x * 60000
            ms = 1601481600000 + cc
            tdSql.execute(
                f"insert into {tb} values ({ms} , NULL , NULL , NULL , NULL , NULL )"
            )
            i = i + 1

        tdLog.info(f"=============== step3: tb")

        tdSql.query(
            f"select sum(tbcol) from stb partition by tbname interval(1s) slimit 1 soffset 1;"
        )
        tdSql.query(
            f"select sum(tbcol) from stb partition by tbname interval(1s) slimit 2 soffset 4 limit 10 offset 1;"
        )
        tdSql.query(
            f"select sum(tbcol) from stb partition by tbname interval(1s) slimit 1 soffset 1;"
        )
        tdSql.query(
            f"select sum(tbcol) from stb partition by tbname interval(1s) slimit 2 soffset 4 limit 10 offset 1;"
        )
        tdSql.query(
            f"select sum(tbcol) from stb partition by tbname interval(1s) slimit 1 soffset 1;"
        )
        tdSql.query(
            f"select sum(tbcol) from stb partition by tbname interval(1s) slimit 2 soffset 4 limit 10 offset 1;"
        )
        tdSql.query(
            f"select sum(tbcol) from stb partition by tbname interval(1s) slimit 1 soffset 1;"
        )
        tdSql.query(
            f"select sum(tbcol) from stb partition by tbname interval(1s) slimit 2 soffset 4 limit 10 offset 1;"
        )
        tdSql.query(
            f"select sum(tbcol) from stb partition by tbname interval(1s) slimit 1 soffset 1;"
        )
        tdSql.query(
            f"select sum(tbcol) from stb partition by tbname interval(1s) slimit 2 soffset 4 limit 10 offset 1;"
        )

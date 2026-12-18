# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0-or-later"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
# FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import time

from new_test_framework.utils import tdLog, tdSql


class TestTagIndexOperatorsBoundary:
    DB = "idx_ops_bnd"
    LONG_VC = "a" * 64
    LONG_NC = "b" * 32

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdSql.execute(f"drop database if exists {cls.DB}")
        tdSql.execute(f"create database {cls.DB} vgroups 1")
        tdSql.execute(f"use {cls.DB}")
        tdSql.execute(
            "create stable stb (ts timestamp, v int) tags "
            "(t_ti tinyint, t_si smallint, t_ii int, t_bi bigint, t_d double, "
            "t_vc varchar(64), t_nc nchar(32), t_b bool, t_nul int)"
        )
        for col in ("t_si", "t_ii", "t_bi", "t_d", "t_vc", "t_nc", "t_b", "t_nul"):
            tdSql.execute(f"create index i_bnd_{col} on stb({col})")
        # t_ti is the first tag column and has the default tag index automatically.
        tdSql.execute(
            "create table cmin using stb tags("
            "-128,-32768,-2147483648,-9223372036854775808,-100.5,'','',false,null)"
        )
        tdSql.execute(
            f"create table cmax using stb tags("
            f"127,32767,2147483647,9223372036854775807,100.5,'{cls.LONG_VC}','{cls.LONG_NC}',true,null)"
        )
        tdSql.execute(
            "create table czero using stb tags(0,0,0,0,0.0,'0','0',false,null)"
        )
        tdSql.execute(
            "create table cnull using stb tags(null,null,null,null,null,null,null,null,null)"
        )
        tdSql.execute(
            "create table cmid using stb tags(1,1,1,1,1.5,'abc','xyz',true,null)"
        )
        tdSql.execute(
            "insert into cmin values(now,1) cmax values(now,2) czero values(now,3) "
            "cnull values(now,4) cmid values(now,5)"
        )

    def teardown_class(cls):
        tdSql.execute(f"drop database if exists {cls.DB}")

    @staticmethod
    def _count(sql, expected):
        tdSql.query(sql)
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expected)

    @staticmethod
    def _assert_tag_index(sql, expected=True, timeout=60.0):
        # Index metadata propagation to the planner is asynchronous after CREATE/DROP INDEX.
        deadline = time.time() + timeout
        while True:
            tdSql.query(f"explain verbose true {sql}")
            plan_text = "\n".join(str(tdSql.getData(i, 0)) for i in range(tdSql.queryRows))
            has_tag_index = "Tag Index Filter" in plan_text
            if has_tag_index == expected:
                return
            if time.time() >= deadline:
                raise AssertionError(
                    f"expected Tag Index Filter={expected} for query: {sql}\nplan:\n{plan_text}"
                )
            time.sleep(0.2)

    def test_tag_type_and_value_boundaries(self):
        """Tag index operator boundary values across tag types and NULLs

        1. Verify integer min/max values (tinyint/smallint/int/bigint) through IN, equality and ranges
        2. Verify empty and maximum-length VARCHAR/NCHAR probes, boolean IN and NULL/IS NULL combinations
        3. Verify 500-element IN lists, duplicate elements and NULL elements

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add boundary coverage for tag index operators (6554491996)

        """
        tdSql.execute(f"use {self.DB}")
        self._count("select count(*) from stb where t_ti in (-128,127)", 2)
        self._count("select count(*) from stb where t_ti = -128", 1)
        self._count("select count(*) from stb where t_ti >= -128 and t_ti <= -128", 1)
        self._count("select count(*) from stb where -128 <= t_ti", 4)
        self._count("select count(*) from stb where t_si in (-32768,32767)", 2)
        self._count("select count(*) from stb where t_ii in (-2147483648,2147483647)", 2)
        self._count("select count(*) from stb where t_ii in (0,0,0)", 1)
        self._count("select count(*) from stb where t_ii in (1,'1')", 1)
        self._count("select count(*) from stb where t_bi in (-9223372036854775808,9223372036854775807)", 2)
        self._count("select count(*) from stb where t_ti > -128 and t_ti < 127", 2)
        self._count("select count(*) from stb where t_ti in (1, null)", 1)

        self._count("select count(*) from stb where t_vc in ('')", 1)
        self._count("select count(*) from stb where t_vc in ('','0','abc')", 3)
        self._count(f"select count(*) from stb where t_vc = '{self.LONG_VC}'", 1)
        self._count("select count(*) from stb where t_nc in ('','xyz')", 2)
        self._count(f"select count(*) from stb where t_nc = '{self.LONG_NC}'", 1)
        self._count("select count(*) from stb where t_b in (true,false)", 4)
        self._count("select count(*) from stb where true = t_b", 2)
        self._count("select count(*) from stb where false = t_b", 2)

        self._count("select count(*) from stb where t_nul is null", 5)
        self._count("select count(*) from stb where t_nul is not null", 0)
        self._count("select count(*) from stb where t_ti is null", 1)
        self._count("select count(*) from stb where t_ti is not null", 4)
        self._count("select count(*) from stb where t_ti is null and t_nul is null", 1)
        self._count("select count(*) from stb where t_ti is null or t_nul is null", 5)

        self._count("select count(*) from stb where t_d in (0.0,1.5)", 2)
        self._count("select count(*) from stb where t_d >= 0.0 and t_d <= 1.5", 2)

        values = ",".join(str(i) for i in range(-250, 250))
        self._count(f"select count(*) from stb where t_ti in ({values})", 4)

        self._assert_tag_index("select count(*) from stb where t_ti in (-128,127)")
        self._assert_tag_index(
            "select count(*) from stb where t_bi in (-9223372036854775808,9223372036854775807)"
        )

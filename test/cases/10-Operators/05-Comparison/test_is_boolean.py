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


class TestIsBooleanOperator:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_is_boolean_operator(self):
        """IS [NOT] TRUE / FALSE / UNKNOWN boolean tests.

        1. NULL, numeric, string and BOOL column inputs
        2. SELECT projection and WHERE filtering
        3. IS precedence with AND and non-reserved UNKNOWN alias

        Since: v3.5.0.0

        Labels: common,ci,integration,functional
        
        Jira: None
        """
        tdSql.prepare("db_is_bool", drop=True)
        tdSql.execute("use db_is_bool;")
        tdSql.execute("create table tb_bool (ts timestamp, b bool, v int, s binary(32));")
        tdSql.execute("insert into tb_bool values ('2026-01-01 00:00:00', null, null, null);")
        tdSql.execute("insert into tb_bool values ('2026-01-01 00:00:01', false, 0, '0');")
        tdSql.execute("insert into tb_bool values ('2026-01-01 00:00:02', true, 7, '1');")
        tdSql.execute("insert into tb_bool values ('2026-01-01 00:00:03', false, 0, 'abc');")

        # rows: NULL, '0', '1', 'abc'
        expected = [
            (0, 0, 1, 1, 1, 0),
            (0, 1, 0, 1, 0, 1),
            (1, 0, 0, 0, 1, 1),
            (0, 1, 0, 1, 0, 1),
        ]
        tdSql.query(
            "select v is true, v is false, v is unknown, "
            "v is not true, v is not false, v is not unknown "
            "from tb_bool order by ts;"
        )
        tdSql.checkRows(4)
        for row, values in enumerate(expected):
            for col, value in enumerate(values):
                tdSql.checkData(row, col, value)

        tdSql.query("select s is true, s is false, b is true, b is false from tb_bool order by ts;")
        tdSql.checkRows(4)
        string_bool_expected = [(0, 0, 0, 0), (0, 1, 0, 1), (1, 0, 1, 0), (0, 1, 0, 1)]
        for row, values in enumerate(string_bool_expected):
            for col, value in enumerate(values):
                tdSql.checkData(row, col, value)

        tdSql.query("select count(*) from tb_bool where v is unknown;")
        tdSql.checkData(0, 0, 1)
        tdSql.query("select count(*) from tb_bool where v is not true;")
        tdSql.checkData(0, 0, 3)
        tdSql.query("select count(*) from tb_bool where v is false and s is false;")
        tdSql.checkData(0, 0, 2)

        tdSql.query("select v as unknown, s as `true`, b as `false` from tb_bool order by ts limit 1;")
        tdSql.checkRows(1)

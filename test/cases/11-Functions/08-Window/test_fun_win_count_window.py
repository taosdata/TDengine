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


class TestFunCountWindow:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_fun_win_count_window(self):
        """ Fun: COUNT_WINDOW()

        1. COUNT_WINDOW(count) and COUNT_WINDOW(count, sliding)
        2. COUNT_WINDOW(count, sliding, column) skips rows whose column is NULL
        3. COUNT_WINDOW with a column argument combined with a WHERE clause
        4. Same results under serial, auto and hinted parallel plans

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-25 dapan1121 Add COUNT_WINDOW column-argument coverage

        """

        self.prepare_data()
        self.count_window_basic()
        self.count_window_with_where_and_parallel()

    def prepare_data(self):
        tdSql.execute("drop database if exists cw_col")
        tdSql.execute("create database cw_col")
        tdSql.execute("use cw_col")
        tdSql.execute("create stable st(ts timestamp, v int) tags(gid int)")
        tdSql.execute("create table t1 using st tags(1)")
        tdSql.execute("create table t2 using st tags(2)")

        base = 1620000000000
        rows1 = []
        rows2 = []
        for i in range(200):
            v1 = "NULL" if i % 7 == 0 else str(i)
            v2 = "NULL" if i % 11 == 0 else str(i * 2)
            rows1.append(f"({base + i * 1000},{v1})")
            rows2.append(f"({base + i * 1000 + 500},{v2})")
        for s in range(0, 200, 100):
            tdSql.execute("insert into t1 values " + " ".join(rows1[s:s + 100]))
            tdSql.execute("insert into t2 values " + " ".join(rows2[s:s + 100]))

        tdSql.query("select count(*) from st")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 400)

    def emitted_rows(self, sql):
        tdSql.query(sql)
        return len(tdSql.queryResult)

    def count_window_basic(self):
        # The two-argument form counts every row; the column form first removes the rows
        # whose column is NULL, so it emits fewer windows over the same input.
        plain = self.emitted_rows("select _wstart, count(*) from t1 count_window(10, 5)")
        with_col = self.emitted_rows("select _wstart, count(*) from t1 count_window(10, 5, v)")
        assert plain == 40, plain
        assert with_col == 35, with_col

        # With a sliding step the column form must still start its first window at the
        # first non-NULL row.
        tdSql.query("select cast(_wstart as bigint), count(*) from t1 count_window(10, 5, v)")
        first = tdSql.queryResult[0]
        # i == 0 is NULL, so the first counted row is ts+1000; windows advance by 5 rows,
        # which are 1000 ms apart once the NULL row is removed.
        assert first[0] == 1620000001000, first
        assert first[1] == 10, first

    def count_window_with_where_and_parallel(self):
        serial = "select _wstart, count(*), sum(v) from st where v > 5 count_window(10, 5, v)"
        # A WHERE clause makes the translator merge the implicit <col> IS NOT NULL check
        # into the already translated WHERE. The merged AND condition used to keep an
        # unset resType and every such query failed with "invalid input" (0x8000070F).
        tdSql.query(serial)
        serial_rows = sorted(tdSql.queryResult)
        assert len(serial_rows) > 0
        # v > 5 implies v IS NOT NULL, so dropping the column argument must not change
        # the result.
        tdSql.query("select _wstart, count(*), sum(v) from st where v > 5 count_window(10, 5)")
        assert sorted(tdSql.queryResult) == serial_rows

        auto_sql = ("select /*+ PARA_CONTROL(true, 4, table, range, false, keep, concurrent, false, 'none') */ "
                    "_wstart, count(*), sum(v) from st where v > 5 count_window(10, 5, v)")
        tdSql.query(auto_sql)
        assert sorted(tdSql.queryResult) == serial_rows

        hint_sql = ("select /*+ PARA_CONTROL(true, 4, table, range, false, keep, concurrent, false, "
                    "'window(all, 4, table, range)') */ "
                    "_wstart, count(*), sum(v) from st where v > 5 count_window(10, 5, v)")
        tdSql.query(hint_sql)
        assert sorted(tdSql.queryResult) == serial_rows

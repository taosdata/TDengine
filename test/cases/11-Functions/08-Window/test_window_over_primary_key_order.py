# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but
# WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY
# or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public
# License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

from new_test_framework.utils import tdLog, tdSql

TS = [f"2026-01-01 00:00:0{i}.000" for i in range(4)]
TS_DESC = list(reversed(TS))


class TestWindowOverPrimaryKeyOrder:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdSql.prepare(dbname="window_over_pk_order", drop=True)
        tdSql.execute("create table meters (ts timestamp, voltage int)")
        tdSql.execute(
            "insert into meters values "
            "('2026-01-01 00:00:00', 10) "
            "('2026-01-01 00:00:01', 11) "
            "('2026-01-01 00:00:02', 20) "
            "('2026-01-01 00:00:03', 30)"
        )
        tdSql.execute("create table part_meters (ts timestamp, voltage int, group_id int)")
        tdSql.execute(
            "insert into part_meters values "
            "('2026-01-01 00:00:00', 10, 1) "
            "('2026-01-01 00:00:01', 11, 2) "
            "('2026-01-01 00:00:02', 20, 1) "
            "('2026-01-01 00:00:03', 30, 2)"
        )

    def check(self, sql, expected):
        tdSql.query(sql)
        tdSql.checkRows(len(expected))
        for row, values in enumerate(expected):
            for col, value in enumerate(values):
                tdSql.checkData(row, col, value)

    def test_row_number_primary_key_desc_with_outer_asc(self):
        """Window ORDER BY primary key DESC with outer ORDER BY ts.

        The outer ORDER BY only controls the result display order and must not
        change the window computation order.

        Catalog:
            - Function:Window

        Since: v3.4.4.3

        Labels: common,ci

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7238051638

        History:
            - 2026-12-22 Created
        """
        self.check(
            "select ts, row_number() over(order by ts desc) as rn from meters order by ts",
            list(zip(TS, [4, 3, 2, 1])),
        )
        self.check(
            "select ts, row_number() over(order by ts desc) as rn from meters",
            list(zip(TS_DESC, [1, 2, 3, 4])),
        )
        self.check(
            "select ts, row_number() over(order by ts desc) as rn from meters order by ts desc",
            list(zip(TS_DESC, [1, 2, 3, 4])),
        )
        self.check(
            "select ts, row_number() over(order by ts) as rn from meters order by ts desc",
            list(zip(TS_DESC, [4, 3, 2, 1])),
        )

    def test_value_funcs_primary_key_desc_with_outer_asc(self):
        """Value window functions follow the window ORDER BY direction.

        Whole-partition frames must see values in ts DESC order even when the
        result is displayed in ts ASC order.

        Catalog:
            - Function:Window

        Since: v3.4.4.3

        Labels: common,ci

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7238051638

        History:
            - 2026-12-22 Created
        """
        frame = "rows between unbounded preceding and unbounded following"
        self.check(
            "select "
            f"first_value(voltage) over(order by ts desc {frame}), "
            f"last_value(voltage) over(order by ts desc {frame}), "
            f"nth_value(voltage, 2) over(order by ts desc {frame}) "
            "from meters order by ts",
            [(30, 10, 20)] * 4,
        )
        self.check(
            "select "
            f"first_value(voltage) over(order by voltage desc {frame}), "
            f"last_value(voltage) over(order by voltage desc {frame}), "
            f"nth_value(voltage, 2) over(order by voltage desc {frame}) "
            "from meters order by ts",
            [(30, 10, 20)] * 4,
        )

    def test_partition_subquery_and_multiple_specs(self):
        """Conflicting outer order with partitions, subqueries and two specs.

        Verify the outer order does not change window computation when the
        window has partitions, appears in a subquery, or uses multiple specs.

        Catalog:
            - Function:Window

        Since: v3.4.4.3

        Labels: common,ci

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7238051638

        History:
            - 2026-12-22 Created
        """
        self.check(
            "select ts, group_id, "
            "row_number() over(partition by group_id order by ts desc) as rn "
            "from part_meters order by ts",
            list(zip(TS, [1, 2, 1, 2], [2, 2, 1, 1])),
        )
        self.check(
            "select rn from ("
            "select ts, row_number() over(order by ts desc) as rn from meters"
            ") order by ts",
            [(4,), (3,), (2,), (1,)],
        )
        self.check(
            "select ts, row_number() over(order by ts desc) as rn, "
            "row_number() over(order by voltage desc) as rnv "
            "from meters order by ts",
            list(zip(TS, [4, 3, 2, 1], [4, 3, 2, 1])),
        )

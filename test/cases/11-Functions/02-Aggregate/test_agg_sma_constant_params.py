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

# -*- coding: utf-8 -*-

"""Aggregate functions with constant / constant-expression arguments.

Covers the SMA path (one-row block materialization) and the data path for
constant arguments: count/sum/avg/min/max/spread/percentile, scalar
expressions, NULL constants, empty input, filters, time ranges, GROUP BY,
PARTITION BY, interval windows, DISTINCT, derived tables and plan shape.

Data is flushed on a database created with stt_trigger 1 so the blocks are
committed to data files with block SMA, which is the only layout where the
one-row SMA block path is exercised (in-memory STT blocks fall back to the
data path and mask the issue).
"""

import re
import time

from new_test_framework.utils import tdLog, tdSql


class TestAggSmaConstantParams:
    db = "db_sma_const"
    tb = "d1"
    tb_null = "d_null"
    empty_tb = "d_empty"
    stb = "st_const"
    child_num = 3
    row_num = 10000
    null_row_num = 10000
    child_row_num = 1000
    base_ts = 1640966400000  # fixed epoch milliseconds, deterministic data

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

        # stt_trigger 1 makes flush() commit the memtable into .data/.sma files;
        # otherwise the scan cannot load block SMA and silently reads data.
        tdSql.prepare(
            dbname=cls.db,
            drop=True,
            vgroups=1,
            replica=cls.replicaVar,
            keep=36500,
            stt_trigger=1,
        )

        cls._create_table(cls.tb)
        cls._insert_rows(cls.tb, cls.row_num)

        # Every 10th row has a NULL column value: count(voltage)=9000 while
        # count(constant) must still count all 10000 physical rows.
        cls._create_table(cls.tb_null)
        cls._insert_rows(cls.tb_null, cls.null_row_num, null_every=10)

        cls._create_table(cls.empty_tb)

        tdSql.execute(f"create stable {cls.stb} (ts timestamp, v int) tags(t int)")
        for i in range(cls.child_num):
            child = f"ct{i}"
            tdSql.execute(f"create table {child} using {cls.stb} tags({i})")
            cls._insert_rows(child, cls.child_row_num, ts_offset=i * cls.child_row_num)

        tdSql.execute(f"flush database {cls.db}")

    @staticmethod
    def _create_table(tb):
        tdSql.execute(f"create table {tb} (ts timestamp, voltage int)")

    @classmethod
    def _insert_rows(cls, tb, rows, null_every=0, ts_offset=0, batch=1000):
        for start in range(0, rows, batch):
            end = min(start + batch, rows)
            values = []
            for i in range(start, end):
                ts = cls.base_ts + (ts_offset + i) * 1000
                if null_every and i % null_every == 0:
                    values.append(f"({ts}, null)")
                else:
                    values.append(f"({ts}, {i % 100})")
            tdSql.execute(f"insert into {tb} values " + " ".join(values))

    @staticmethod
    def _explain(sql):
        tdSql.query(f"explain {sql}")
        return "\n".join(str(row[0]) for row in tdSql.queryResult)

    @staticmethod
    def _assert_sma_runtime(sql):
        # flush database returns before the vnode commit thread has persisted the
        # data files and their SMA; poll until the block SMA is visible.
        deadline = time.time() + 30
        while True:
            tdSql.query(f"explain analyze verbose true {sql}")
            text = "\n".join(str(row[0]) for row in tdSql.queryResult)
            match = re.search(r"sma_load_blocks=(\d+)", text)
            assert match is not None, f"SMA runtime stats missing in explain output:\n{text}"
            if int(match.group(1)) > 0 or time.time() >= deadline:
                break
            time.sleep(0.2)
        assert int(match.group(1)) > 0, f"No block SMA loaded at runtime:\n{text}"

    def test_count_sum_constant(self):
        """常数参数的 count/sum 在各数值类型下按物理行数计算

        覆盖 count(常量)、sum(常量)、常量 cast、整数/无符号/浮点/decimal 类型、
        avg/min/max/spread/percentile 以及重复执行的稳定性。

        Since: v3.4.4.2

        Labels: common,ci,integration,functional,sma

        Jira: 7186366553

        History:
            - 2026-11-30 Wei Pan Created
        """
        row_num = self.row_num
        tb = self.tb

        core_sql = (
            f"select count(cast(1 as int)), sum(cast(1 as int)), sum(1), "
            f"count(1), count(voltage) from {tb}"
        )
        for _ in range(3):  # stable on repeated execution, not a cache effect
            tdSql.query(core_sql)
            tdSql.checkRows(1)
            for col in range(5):
                tdSql.checkData(0, col, row_num)

        tdSql.query(
            f"select count(cast(1 as bigint)), sum(cast(2 as bigint)), sum(cast(3 as smallint)), "
            f"sum(cast(4 as tinyint)), sum(cast(5 as bigint unsigned)) from {tb}"
        )
        for col, value in enumerate([row_num, 2 * row_num, 3 * row_num, 4 * row_num, 5 * row_num]):
            tdSql.checkData(0, col, value)

        tdSql.query(
            f"select sum(cast(-2 as int)), sum(cast(1.5 as double)), sum(cast(1.25 as float)) from {tb}"
        )
        tdSql.checkData(0, 0, -2 * row_num)
        tdSql.checkData(0, 1, 1.5 * row_num, tolerance=0.001)
        tdSql.checkData(0, 2, 1.25 * row_num, tolerance=0.001)

        tdSql.query(
            f"select avg(cast(1 as int)), min(cast(-3 as int)), max(cast(-3 as int)), "
            f"spread(cast(1 as int)) from {tb}"
        )
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, -3)
        tdSql.checkData(0, 2, -3)
        tdSql.checkData(0, 3, 0)

        tdSql.query(f"select percentile(cast(1 as int), 50) from {tb}")
        tdSql.checkData(0, 0, 1, tolerance=0.001)
        tdSql.query(f"select percentile(cast(1 as int), 50, 90) from {tb}")
        tdSql.checkData(0, 0, "[1.000000, 1.000000]")

        # Decimal constants keep the per-row data path and must stay exact.
        tdSql.query(
            f"select sum(cast(1 as decimal(10,2))) = cast(10000.00 as decimal(10,2)), "
            f"avg(cast(2 as decimal(10,2))) = cast(2.00 as decimal(10,2)) from {tb}"
        )
        tdSql.checkData(0, 0, True)
        tdSql.checkData(0, 1, True)

        # The runtime must actually consume block SMA, not silently read data.
        self._assert_sma_runtime(f"select sum(1) from {tb}")
        self._assert_sma_runtime(f"select sum(cast(1 as int)) from {tb}")

    def test_scalar_constant_expressions(self):
        """常量与标量运算组合作为聚合参数

        覆盖算术运算、cast、abs/round/ceil/floor/sqrt/pow、取模、CASE WHEN
        以及字符串常量转换。

        Since: v3.4.4.2

        Labels: common,ci,integration,functional,sma

        Jira: 7186366553

        History:
            - 2026-11-30 Wei Pan Created
        """
        row_num = self.row_num
        tb = self.tb

        tdSql.query(
            f"select sum(abs(-5)), sum(round(1.6)), sum(ceil(1.2)), sum(floor(1.8)), "
            f"sum(sqrt(9)), sum(pow(2,3)) from {tb}"
        )
        expected = [5 * row_num, 2 * row_num, 2 * row_num, 1 * row_num, 3 * row_num, 8 * row_num]
        for col, value in enumerate(expected):
            tdSql.checkData(0, col, value, tolerance=0.001)

        tdSql.query(
            f"select sum(1 + 2), sum(cast(1 as int) * 2), sum(-(-5)), sum(1.5 * 2), "
            f"sum(cast('3' as bigint) + 4), sum(10 % 3) from {tb}"
        )
        expected = [3 * row_num, 2 * row_num, 5 * row_num, 3.0 * row_num, 7 * row_num, 1 * row_num]
        for col, value in enumerate(expected):
            tdSql.checkData(0, col, value, tolerance=0.001)

        tdSql.query(
            f"select sum(case when 1=1 then 7 else 0 end), count(case when 1=1 then 7 else 0 end), "
            f"count(case when 1=0 then 1 end), sum(case when 1=0 then 1 end) from {tb}"
        )
        tdSql.checkData(0, 0, 7 * row_num)
        tdSql.checkData(0, 1, row_num)
        tdSql.checkData(0, 2, 0)
        tdSql.checkData(0, 3, None)

        # A non-numeric string cast evaluates to 0 but stays non-NULL, so it still
        # counts every physical row.
        tdSql.query(f"select count(cast('abc' as int)), sum(cast('abc' as int)) from {tb}")
        tdSql.checkData(0, 0, row_num)
        tdSql.checkData(0, 1, 0)

        tdSql.query(
            f"select count(cast('abc' as varchar(10))), min(cast('abc' as varchar(10))), "
            f"max(cast('abd' as varchar(10))) from {tb}"
        )
        tdSql.checkData(0, 0, row_num)
        tdSql.checkData(0, 1, "abc")
        tdSql.checkData(0, 2, "abd")

    def test_null_constants(self):
        """NULL 常量与求值为 NULL 的常量表达式

        覆盖 count/sum/avg/min/max 对 NULL 常量、NULL cast、NULL 算术和
        条件表达式的处理，以及含 NULL 数据列时常量聚合的行数语义。

        Since: v3.4.4.2

        Labels: common,ci,integration,functional,sma

        Jira: 7186366553

        History:
            - 2026-11-30 Wei Pan Created
        """
        row_num = self.row_num
        tb = self.tb

        tdSql.query(f"select count(null), sum(null), avg(null), min(null), max(null) from {tb}")
        tdSql.checkData(0, 0, 0)
        for col in range(1, 5):
            tdSql.checkData(0, col, None)

        tdSql.query(
            f"select count(cast(null as bigint)), sum(cast(null as bigint)), "
            f"avg(cast(null as int)), min(cast(null as double)) from {tb}"
        )
        tdSql.checkData(0, 0, 0)
        for col in range(1, 4):
            tdSql.checkData(0, col, None)

        tdSql.query(f"select count(1 + null), sum(1 + null), count(null) + sum(1) from {tb}")
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, row_num)

        # The column is NULL every 10th row: count(voltage)=9000, but the
        # constant argument is non-NULL and counts all 10000 physical rows.
        nonzero = self.null_row_num - self.null_row_num // 10
        tdSql.query(
            f"select count(voltage), count(cast(1 as int)), sum(1), sum(cast(1 as int)), "
            f"avg(cast(2 as int)), min(cast(-1 as int)), max(cast(-1 as int)), "
            f"spread(cast(1 as int)) from {self.tb_null}"
        )
        tdSql.checkData(0, 0, nonzero)
        tdSql.checkData(0, 1, self.null_row_num)
        tdSql.checkData(0, 2, self.null_row_num)
        tdSql.checkData(0, 3, self.null_row_num)
        tdSql.checkData(0, 4, 2)
        tdSql.checkData(0, 5, -1)
        tdSql.checkData(0, 6, -1)
        tdSql.checkData(0, 7, 0)

        # 90 non-NULL values per 100 rows: 100 blocks * 4500 = 450000.
        tdSql.query(f"select count(voltage), sum(voltage), avg(voltage) from {self.tb_null}")
        tdSql.checkData(0, 0, nonzero)
        tdSql.checkData(0, 1, 450000)
        tdSql.checkData(0, 2, 50.0, tolerance=0.001)

    def test_empty_table(self):
        """空表上的常量聚合语义

        count(常量) 返回 0，sum/avg/min/max 返回 NULL，count(1)=0。

        Since: v3.4.4.2

        Labels: common,ci,integration,functional,sma

        Jira: 7186366553

        History:
            - 2026-11-30 Wei Pan Created
        """
        tdSql.query(
            f"select count(cast(1 as int)), sum(cast(1 as int)), sum(1), avg(1), "
            f"min(1), max(1), count(1), count(null) from {self.empty_tb}"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)
        for col in range(1, 6):
            tdSql.checkData(0, col, None)
        tdSql.checkData(0, 6, 0)
        tdSql.checkData(0, 7, 0)

    def test_filter_and_time_range(self):
        """过滤与时间范围下常量聚合的结果

        带 WHERE 时切到数据路径；整块时间范围仍走 SMA 路径，结果都必须正确。

        Since: v3.4.4.2

        Labels: common,ci,integration,functional,sma

        Jira: 7186366553

        History:
            - 2026-11-30 Wei Pan Created
        """
        row_num = self.row_num
        tb = self.tb
        base = self.base_ts

        tdSql.query(
            f"select count(cast(1 as int)), sum(cast(1 as int)), sum(1), sum(voltage), avg(voltage) "
            f"from {tb} where voltage > -1"
        )
        for col in range(3):
            tdSql.checkData(0, col, row_num)
        tdSql.checkData(0, 3, 495000)
        tdSql.checkData(0, 4, 49.5, tolerance=0.001)

        tdSql.query(
            f"select count(cast(1 as int)), sum(cast(1 as int)), sum(voltage), avg(voltage) "
            f"from {tb} where voltage in (1, 2)"
        )
        tdSql.checkData(0, 0, 200)
        tdSql.checkData(0, 1, 200)
        tdSql.checkData(0, 2, 300)
        tdSql.checkData(0, 3, 1.5, tolerance=0.001)

        # 4096 rows: the full first data block if the block size is 4096, else a
        # partially covered block served from real data.
        tdSql.query(
            f"select count(cast(1 as int)), sum(cast(1 as int)), sum(1) from {tb} "
            f"where ts >= {base} and ts <= {base + 4095 * 1000}"
        )
        for col in range(3):
            tdSql.checkData(0, col, 4096)

        tdSql.query(
            f"select count(cast(1 as int)), sum(cast(1 as int)), sum(1) from {tb} "
            f"where ts >= {base} and ts <= {base + (row_num - 1) * 1000}"
        )
        for col in range(3):
            tdSql.checkData(0, col, row_num)

        # Constant aggregates mixed with real-column SMA aggregates.
        tdSql.query(
            f"select sum(1), max(voltage), min(voltage), avg(voltage), count(voltage), sum(voltage) from {tb}"
        )
        tdSql.checkData(0, 0, row_num)
        tdSql.checkData(0, 1, 99)
        tdSql.checkData(0, 2, 0)
        tdSql.checkData(0, 3, 49.5, tolerance=0.001)
        tdSql.checkData(0, 4, row_num)
        tdSql.checkData(0, 5, 495000)

    def test_group_partition_having(self):
        """分组、分区与 HAVING 下常量聚合

        GROUP BY / PARTITION BY 每个组内 count(常量)/sum(常量) 等于组内行数；
        超级表按 tag/tbname 分组同样正确。

        Since: v3.4.4.2

        Labels: common,ci,integration,functional,sma

        Jira: 7186366553

        History:
            - 2026-11-30 Wei Pan Created
        """
        group_rows = self.row_num // 100  # 100 groups, 100 rows each

        tdSql.query(
            f"select voltage, sum(1), count(cast(1 as int)), count(1) from {self.tb} group by voltage"
        )
        tdSql.checkRows(100)
        groups = {}
        for row in range(tdSql.queryRows):
            groups[tdSql.queryResult[row][0]] = tuple(tdSql.queryResult[row][1:])
        assert set(groups) == set(range(100)), f"unexpected groups: {sorted(groups)}"
        for key, values in groups.items():
            assert values == (group_rows, group_rows, group_rows), f"group {key}: {values}"

        tdSql.query(f"select voltage, sum(1), count(cast(1 as int)) from {self.tb} partition by voltage")
        tdSql.checkRows(100)
        parts = {}
        for row in range(tdSql.queryRows):
            parts[tdSql.queryResult[row][0]] = tuple(tdSql.queryResult[row][1:])
        assert set(parts) == set(range(100)), f"unexpected partitions: {sorted(parts)}"
        for key, values in parts.items():
            assert values == (group_rows, group_rows), f"partition {key}: {values}"

        tdSql.query(f"select count(cast(1 as int)), sum(cast(1 as int)) from {self.tb} having count(1) > 0")
        tdSql.checkData(0, 0, self.row_num)
        tdSql.checkData(0, 1, self.row_num)

        # A constant group key keeps the SMA path; every aggregate must still see all rows.
        tdSql.query(
            f"select cast(1 as int), count(cast(1 as int)), sum(cast(1 as int)), sum(1), count(1) "
            f"from {self.tb} group by cast(1 as int)"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        for col in range(1, 5):
            tdSql.checkData(0, col, self.row_num)

        # Super table: 3 children * 1000 rows.
        tdSql.query(f"select count(cast(1 as int)), sum(1), count(v) from {self.stb}")
        total = self.child_num * self.child_row_num
        for col in range(3):
            tdSql.checkData(0, col, total)

        tdSql.query(f"select t, count(cast(1 as int)), sum(1) from {self.stb} group by t")
        tdSql.checkRows(self.child_num)
        tags = {}
        for row in range(tdSql.queryRows):
            tags[tdSql.queryResult[row][0]] = tuple(tdSql.queryResult[row][1:])
        assert set(tags) == set(range(self.child_num)), f"unexpected tags: {sorted(tags)}"
        for key, values in tags.items():
            assert values == (self.child_row_num, self.child_row_num), f"tag {key}: {values}"

        tdSql.query(f"select tbname, count(cast(1 as int)), sum(1) from {self.stb} partition by tbname")
        tdSql.checkRows(self.child_num)
        tbs = {}
        for row in range(tdSql.queryRows):
            tbs[tdSql.queryResult[row][0]] = tuple(tdSql.queryResult[row][1:])
        assert set(tbs) == {f"ct{i}" for i in range(self.child_num)}, f"unexpected tables: {sorted(tbs)}"
        for key, values in tbs.items():
            assert values == (self.child_row_num, self.child_row_num), f"table {key}: {values}"

    def test_interval_window(self):
        """INTERVAL 窗口内常量聚合

        每个窗口内 count(常量)、count(1)、sum(常量) 一致，且所有窗口求和等于总行数。

        Since: v3.4.4.2

        Labels: common,ci,integration,functional,sma

        Jira: 7186366553

        History:
            - 2026-11-30 Wei Pan Created
        """
        tdSql.query(
            f"select count(cast(1 as int)), sum(cast(1 as int)), sum(1), count(1) "
            f"from {self.tb} interval(1000s)"
        )
        assert tdSql.queryRows > 1, "interval query should produce multiple windows"
        total = 0
        counts = []
        for row in range(tdSql.queryRows):
            count_const = tdSql.queryResult[row][0]
            sum_const = tdSql.queryResult[row][1]
            sum_one = tdSql.queryResult[row][2]
            count_one = tdSql.queryResult[row][3]
            assert count_const == sum_const == sum_one == count_one, (
                f"window {row} mismatch: {tdSql.queryResult[row]}"
            )
            total += count_const
            counts.append(count_const)
        assert total == self.row_num, f"interval rows total {total} != {self.row_num}"

        # base_ts is 400s into the first 1000s-aligned window: 600 rows in the first
        # partial window, 9 full windows, 400 rows in the last partial window.
        offset = (self.base_ts // 1000) % 1000
        expected = [1000 - offset] + [1000] * 9 + [offset]
        assert counts == expected, f"interval window counts {counts} != {expected}"

    def test_distinct_derived_and_no_from(self):
        """DISTINCT、派生表与无 FROM 查询中的常量聚合

        count/sum(DISTINCT 常量) 为 1；派生表上的常量聚合按派生行数计算；
        无 FROM 查询返回一行。

        Since: v3.4.4.2

        Labels: common,ci,integration,functional,sma

        Jira: 7186366553

        History:
            - 2026-11-30 Wei Pan Created
        """
        tdSql.query(
            f"select count(distinct cast(1 as int)), sum(distinct cast(1 as int)), "
            f"count(distinct cast('x' as varchar(10))), count(distinct cast(null as int)) from {self.tb}"
        )
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(0, 3, 0)

        tdSql.query(
            f"select count(cast(1 as int)), sum(cast(1 as int)), sum(1) "
            f"from (select voltage from {self.tb} where voltage > 50) t"
        )
        for col in range(3):
            tdSql.checkData(0, col, 4900)

        tdSql.query("select count(cast(1 as int))")
        tdSql.checkData(0, 0, 1)
        tdSql.query("select sum(cast(1 as int))")
        tdSql.checkData(0, 0, 1)
        tdSql.query("select count(null), sum(null)")
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(0, 1, None)

    def test_plan_shape(self):
        """常量聚合的计划形态

        sum(常量) 保持 data_load=sma；count(常量表达式) 改写为 count(ts) 后
        为 data_load=no；decimal 常量走 data_load=data 的数据路径。

        Since: v3.4.4.2

        Labels: common,ci,integration,functional,sma

        Jira: 7186366553

        History:
            - 2026-11-30 Wei Pan Created
        """
        plan = self._explain(f"select sum(1) from {self.tb}")
        assert "data_load=sma" in plan, f"sum(1) should use SMA:\n{plan}"

        plan = self._explain(f"select sum(cast(1 as int)) from {self.tb}")
        assert "data_load=sma" in plan, f"sum(constant) should use SMA:\n{plan}"

        plan = self._explain(f"select count(cast(1 as int)) from {self.tb}")
        assert "data_load=no" in plan, f"count(constant) should be rewritten to count(ts):\n{plan}"

        plan = self._explain(f"select sum(cast(1 as decimal(10,2))) from {self.tb}")
        assert "data_load=data" in plan, f"decimal constant should use the data path:\n{plan}"

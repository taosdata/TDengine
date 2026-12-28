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
# FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License
# for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

from new_test_framework.utils import tdLog, tdSql, tdStream
from taos import new_bind_params

import time

FACT = {
    0: 1,
    1: 1,
    2: 2,
    3: 6,
    4: 24,
    5: 120,
    6: 720,
    7: 5040,
    10: 3628800,
    19: 121645100408832000,
    20: 2432902008176640000,
}


class TestFunScalarFactorial:
    """factorial(expr) coverage."""

    def setup_class(cls):
        cls.replicaVar = 1
        tdLog.debug(f"start to execute {__file__}")

    def _prepare(self, db):
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} keep 36500")
        tdSql.execute(f"use {db}")

    def _check_scalar(self, sql, expected):
        if not sql.lstrip().lower().startswith("select"):
            sql = f"select {sql}"
        tdSql.query(sql)
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expected)

    def _check_rows(self, sql, expected_rows):
        tdSql.query(sql)
        tdSql.checkRows(len(expected_rows))
        for row, expected in enumerate(expected_rows):
            if not isinstance(expected, (tuple, list)):
                expected = (expected,)
            for col, value in enumerate(expected):
                tdSql.checkData(row, col, value)

    def _wait_stream_trigger(self, stream_names, timeout=120):
        deadline = time.time() + timeout
        found = set()
        while time.time() < deadline:
            names = ",".join(f"'{name}'" for name in stream_names)
            tdSql.query(
                "select stream_name from information_schema.ins_stream_tasks "
                f"where type = 'Trigger' and status = 'Running' and stream_name in ({names})"
            )
            found = {row[0] for row in tdSql.queryResult}
            if found >= set(stream_names):
                tdLog.info(f"stream triggers ready: {sorted(found)}")
                return
            time.sleep(1)
        tdLog.exit(
            f"stream triggers not ready in {timeout}s: expected={stream_names}, found={sorted(found)}"
        )

    def test_factorial_constants(self):
        """Scalar: factorial constants, boundaries and unsigned/decimal inputs

        1. Cover 0..20 factorials including 0!, 1!, 5!, 10!, 19! and 20!.
        2. Cover 21, negative values and NULL returning NULL without errors.
        3. Cover integral and fractional FLOAT/DOUBLE constants with positive truncation.
        4. Cover signed/unsigned integer boundary values without narrowing.
        5. Cover DECIMAL64 and DECIMAL128 integral, truncated fractional and large values.
        6. Verify the result metadata type is BIGINT.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172500237

        History:
            - 2026-12-25 Added FACTORIAL constant and boundary coverage from FS/TS.

        """
        self._prepare("factorial_const")

        samples = (
            ("factorial(0)", FACT[0]),
            ("factorial(1)", FACT[1]),
            ("factorial(5)", FACT[5]),
            ("factorial(10)", FACT[10]),
            ("factorial(19)", FACT[19]),
            ("factorial(20)", FACT[20]),
            ("factorial(21)", None),
            ("factorial(-1)", None),
            ("factorial(-20)", None),
            ("factorial(null)", None),
            ("factorial(0.0)", FACT[0]),
            ("factorial(5.0)", FACT[5]),
            ("factorial(20.0)", FACT[20]),
            ("factorial(1.5)", FACT[1]),
            ("factorial(5.5)", FACT[5]),
            ("factorial(20.5)", FACT[20]),
            ("factorial(-0.5)", None),
            ("factorial(-1.5)", None),
            ("factorial(20.9)", FACT[20]),
            ("factorial(21.5)", None),
            ("factorial(20.000001)", FACT[20]),
            ("factorial(19.999999)", FACT[19]),
            ("factorial(0.000001)", FACT[0]),
            ("factorial(cast(5 as tinyint unsigned))", FACT[5]),
            ("factorial(cast(20 as smallint unsigned))", FACT[20]),
            ("factorial(cast(5 as int unsigned))", FACT[5]),
            ("factorial(cast(4294967295 as int unsigned))", None),
            ("factorial(cast(4294967301 as bigint unsigned))", None),
            ("factorial(cast(9223372036854775808 as bigint unsigned))", None),
            ("factorial(cast(18446744073709551615 as bigint unsigned))", None),
            ("factorial(cast(5.00 as decimal(18,2)))", FACT[5]),
            ("factorial(cast(20.00 as decimal(18,2)))", FACT[20]),
            ("factorial(cast(5.50 as decimal(18,2)))", FACT[5]),
            ("factorial(cast(-0.50 as decimal(18,2)))", None),
            ("factorial(cast(5 as decimal(38,0)))", FACT[5]),
            ("factorial(cast(20 as decimal(38,0)))", FACT[20]),
            ("factorial(cast(21 as decimal(38,0)))", None),
            ("factorial(cast('20.0000000000' as decimal(20,10)))", FACT[20]),
            ("factorial(cast('5.0000000000' as decimal(20,10)))", FACT[5]),
            ("factorial(cast('0.0000000000' as decimal(20,10)))", FACT[0]),
            ("factorial(cast('20.0000000001' as decimal(20,10)))", FACT[20]),
            ("factorial(cast('5.0000000001' as decimal(20,10)))", FACT[5]),
            ("factorial(cast('0.0000000001' as decimal(20,10)))", FACT[0]),
            ("factorial(cast('-1.5000000000' as decimal(20,10)))", None),
            ("factorial(cast('21.0000000000' as decimal(20,10)))", None),
            (
                "factorial(cast('99999999999999999999999999999999999999' as decimal(38,0)))",
                None,
            ),
        )
        for sql, expected in samples:
            self._check_scalar(sql, expected)

        tdSql.query("select factorial(20)")
        assert tdSql.checkDataType(0, 0, "BIGINT")

    def test_factorial_parameter_errors(self):
        """Scalar: factorial parameter validation

        1. Reject zero and multiple parameters with 0x80002801.
        2. Reject string, bool and timestamp parameters with 0x80002802.
        3. Verify the error messages.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172500237

        History:
            - 2026-12-25 Added FACTORIAL parameter error coverage from FS/TS.

        """
        self._prepare("factorial_err")

        num_message = "Invalid number of parameters : factorial"
        type_message = "Invalid parameter data type : factorial"
        tdSql.error(
            "select factorial()",
            expectedErrno=0x80002801,
            expectErrInfo=num_message,
            fullMatched=False,
        )
        tdSql.error(
            "select factorial(1, 2)",
            expectedErrno=0x80002801,
            expectErrInfo=num_message,
            fullMatched=False,
        )
        for sql in (
            "select factorial('5')",
            "select factorial(true)",
            "select factorial(now())",
        ):
            tdSql.error(
                sql,
                expectedErrno=0x80002802,
                expectErrInfo=type_message,
                fullMatched=False,
            )

    def test_factorial_integer_columns(self):
        """Scalar: factorial signed and unsigned integer columns

        1. Cover signed TINYINT/SMALLINT/INT/BIGINT with NULL, negatives, 0..20, 21.
        2. Cover unsigned types beyond signed limits and above INT64.
        3. Verify large unsigned values are not narrowed/wrapped into a valid factorial.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172500237

        History:
            - 2026-12-25 Added FACTORIAL integer column coverage from FS/TS.

        """
        self._prepare("factorial_int")

        tdSql.execute(
            "create table t_signed (ts timestamp, ti tinyint, si smallint, i int, bi bigint)"
        )
        tdSql.execute(
            "insert into t_signed values "
            "(1000,NULL,NULL,NULL,NULL) "
            "(2000,-1,-1,-1,-1) "
            "(3000,0,0,0,0) "
            "(4000,1,1,1,1) "
            "(5000,5,5,5,5) "
            "(6000,20,20,20,20) "
            "(7000,21,21,21,21)"
        )
        signed_expected = [
            None,
            None,
            FACT[0],
            FACT[1],
            FACT[5],
            FACT[20],
            None,
        ]
        self._check_rows(
            "select factorial(ti), factorial(si), factorial(i), factorial(bi) "
            "from t_signed order by ts",
            [tuple([value] * 4) for value in signed_expected],
        )

        tdSql.execute(
            "create table t_unsigned (ts timestamp, uti tinyint unsigned, "
            "usi smallint unsigned, ui int unsigned, ubi bigint unsigned)"
        )
        tdSql.execute(
            "insert into t_unsigned values "
            "(1000,NULL,NULL,NULL,NULL) "
            "(2000,0,0,0,0) "
            "(3000,1,1,1,1) "
            "(4000,255,5,5,5) "
            "(5000,20,20,20,20) "
            "(6000,21,21,21,21) "
            "(7000,255,65535,4294967295,4294967301) "
            "(8000,255,65535,4294967295,9223372036854775808) "
            "(9000,255,65535,4294967295,18446744073709551615)"
        )
        unsigned_expected = [
            (None, None, None, None),
            (FACT[0], FACT[0], FACT[0], FACT[0]),
            (FACT[1], FACT[1], FACT[1], FACT[1]),
            (None, FACT[5], FACT[5], FACT[5]),
            (FACT[20], FACT[20], FACT[20], FACT[20]),
            (None, None, None, None),
            (None, None, None, None),
            (None, None, None, None),
            (None, None, None, None),
        ]
        self._check_rows(
            "select factorial(uti), factorial(usi), factorial(ui), factorial(ubi) "
            "from t_unsigned order by ts",
            unsigned_expected,
        )

    def test_factorial_float_and_decimal_columns(self):
        """Scalar: factorial FLOAT, DOUBLE and DECIMAL columns

        1. Cover NULL, integer values, fractional and out-of-range float/double values.
        2. Cover NaN and +/-Inf returning NULL.
        3. Cover low-precision DECIMAL64 and high-precision DECIMAL128 columns.
        4. Verify positive fractional decimal values truncate toward zero and negatives return NULL.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172500237

        History:
            - 2026-12-25 Added FACTORIAL float and decimal column coverage from FS/TS.

        """
        self._prepare("factorial_float_dec")

        tdSql.execute("create table t_float (ts timestamp, f float, d double)")
        tdSql.execute(
            "insert into t_float values "
            "(1000,NULL,NULL) "
            "(2000,-1,-1) "
            "(3000,-0.5,-0.5) "
            "(4000,-1.5,-1.5) "
            "(5000,0.0,0.0) "
            "(6000,5.0,5.0) "
            "(7000,20.0,20.0) "
            "(8000,21.0,21.0) "
            "(9000,5.5,5.5) "
            "(10000,20.9,20.9) "
            "(11000,21.5,21.5) "
            "(12000,NULL,19.999999) "
            "(13000,NULL,20.000001) "
            "(14000,NULL,0.000001)"
        )
        float_expected = [
            (None, None),
            (None, None),
            (None, None),
            (None, None),
            (FACT[0], FACT[0]),
            (FACT[5], FACT[5]),
            (FACT[20], FACT[20]),
            (None, None),
            (FACT[5], FACT[5]),
            (FACT[20], FACT[20]),
            (None, None),
            (None, FACT[19]),
            (None, FACT[20]),
            (None, FACT[0]),
        ]
        self._check_rows(
            "select factorial(f), factorial(d) from t_float order by ts",
            float_expected,
        )

        tdSql.execute("create table t_special (ts timestamp, f float, d double)")
        statement = self.conn.statement("insert into t_special values (?, ?, ?)")
        try:
            for ts, fv, dv in (
                (1000, float("inf"), float("nan")),
                (2000, float("-inf"), float("inf")),
                (3000, float("nan"), float("-inf")),
                (4000, 1.0, 3.0),
            ):
                params = new_bind_params(3)
                params[0].timestamp(ts)
                params[1].float(fv)
                params[2].double(dv)
                statement.bind_param(params)
                statement.execute()
        finally:
            statement.close()

        tdSql.query("select factorial(f), factorial(d) from t_special order by ts")
        tdSql.checkRows(4)
        for row in range(3):
            tdSql.checkData(row, 0, None)
            tdSql.checkData(row, 1, None)
        tdSql.checkData(3, 0, FACT[1])
        tdSql.checkData(3, 1, FACT[3])

        tdSql.execute("create table t_dec_low (ts timestamp, d decimal(18,2))")
        tdSql.execute(
            "insert into t_dec_low values "
            "(1000,NULL) "
            "(2000,'-0.50') "
            "(3000,'-1.50') "
            "(4000,'0.00') "
            "(5000,'5.00') "
            "(6000,'20.00') "
            "(7000,'21.00') "
            "(8000,'5.50') "
            "(9000,'20.01')"
        )
        self._check_rows(
            "select factorial(d) from t_dec_low order by ts",
            [None, None, None, FACT[0], FACT[5], FACT[20], None, FACT[5], FACT[20]],
        )

        tdSql.execute("create table t_dec_high (ts timestamp, d decimal(38,0))")
        tdSql.execute(
            "insert into t_dec_high values "
            "(1000,NULL) "
            "(2000,-1) "
            "(3000,0) "
            "(4000,5) "
            "(5000,20) "
            "(6000,21) "
            "(7000,'99999999999999999999999999999999999999')"
        )
        self._check_rows(
            "select factorial(d) from t_dec_high order by ts",
            [None, None, FACT[0], FACT[5], FACT[20], None, None],
        )

        tdSql.execute("create table t_dec_scale (ts timestamp, d decimal(38,10))")
        tdSql.execute(
            "insert into t_dec_scale values "
            "(1000,NULL) "
            "(2000,'-1.0000000000') "
            "(3000,'-0.0000000001') "
            "(4000,'0.0000000000') "
            "(5000,'0.0000000001') "
            "(6000,'5.0000000000') "
            "(7000,'5.0000000001') "
            "(8000,'20.0000000000') "
            "(9000,'20.0000000001') "
            "(10000,'21.0000000000')"
        )
        self._check_rows(
            "select factorial(d) from t_dec_scale order by ts",
            [
                None,
                None,
                None,
                FACT[0],
                FACT[0],
                FACT[5],
                FACT[5],
                FACT[20],
                FACT[20],
                None,
            ],
        )

    def test_factorial_expressions_and_context(self):
        """Scalar: factorial expressions and query contexts

        1. Cover arithmetic and nested function expressions.
        2. Cover smart-meter table projection for integer and float columns.
        3. Cover WHERE, ORDER BY, subquery and aggregate contexts.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172500237

        History:
            - 2026-12-25 Added FACTORIAL expression and query context coverage from FS/TS.

        """
        self._prepare("factorial_ctx")

        self._check_scalar("factorial(2 + 3)", FACT[5])
        self._check_scalar("factorial(abs(-5))", FACT[5])
        self._check_scalar("factorial(factorial(0))", FACT[1])

        tdSql.execute(
            "create stable meters (ts timestamp, current float, voltage int) "
            "tags (location varchar(64), groupId int)"
        )
        tdSql.execute(
            "insert into d1001 using meters tags ('Beijing.Chaoyang', 2) values "
            "('2018-10-03 14:38:05.000', 5.0, 5) "
            "('2018-10-03 14:38:15.000', 5.5, 21) "
            "('2018-10-03 14:38:25.000', 20.0, 25) "
            "('2018-10-03 14:38:35.000', 21.0, 7) "
            "('2018-10-03 14:38:45.000', NULL, NULL)"
        )

        tdSql.query("select voltage, factorial(voltage % 21) from meters order by ts")
        tdSql.checkRows(5)
        for row, (voltage, expected) in enumerate(
            ((5, FACT[5]), (21, FACT[0]), (25, FACT[4]), (7, FACT[7]), (None, None))
        ):
            tdSql.checkData(row, 0, voltage)
            tdSql.checkData(row, 1, expected)

        tdSql.query("select voltage, factorial(voltage) from meters order by ts")
        tdSql.checkRows(5)
        for row, expected in enumerate(
            (FACT[5], None, None, FACT[7], None)
        ):
            tdSql.checkData(row, 1, expected)

        tdSql.query("select current, factorial(current) from meters order by ts")
        tdSql.checkRows(5)
        for row, expected in enumerate(
            (FACT[5], FACT[5], FACT[20], None, None)
        ):
            tdSql.checkData(row, 1, expected)

        tdSql.execute(
            "create table t_filter (ts timestamp, id int, f double)"
        )
        tdSql.execute(
            "insert into t_filter values "
            "(1000,3,3.0) "
            "(2000,5,5.0) "
            "(3000,6,5.9) "
            "(4000,5,5.5)"
        )
        self._check_rows(
            "select id from t_filter where factorial(id) = 120 order by ts",
            [5, 5],
        )
        self._check_rows(
            "select id from t_filter where factorial(f) = 120 order by ts",
            [5, 6, 5],
        )

        tdSql.query(
            "select id, factorial(id) as f from t_filter order by f, ts"
        )
        tdSql.checkRows(4)
        ordered = sorted(
            [(3, FACT[3]), (5, FACT[5]), (6, FACT[6]), (5, FACT[5])],
            key=lambda item: item[1],
        )
        for row, (ident, value) in enumerate(ordered):
            tdSql.checkData(row, 0, ident)
            tdSql.checkData(row, 1, value)

        self._check_scalar("select sum(factorial(id)) from t_filter where id = 5", 2 * FACT[5])
        self._check_rows(
            "select c from (select factorial(id) as c from t_filter) where c = 120",
            [FACT[5], FACT[5]],
        )
        tdSql.query("select max(factorial(id)) from t_filter")
        tdSql.checkData(0, 0, FACT[6])

    def test_factorial_virtual_table(self):
        """Scalar: factorial on virtual tables and virtual child tables

        1. Cover virtual normal table projection over integer and float columns.
        2. Cover WHERE filters with factorial equality and IS NULL.
        3. Cover virtual child table under a virtual supertable.
        4. Verify source table data remains unchanged.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172500237

        History:
            - 2026-12-25 Added FACTORIAL virtual table coverage from FS/TS.

        """
        self._prepare("factorial_vtb")

        tdSql.execute("create table src (ts timestamp, n int, f double)")
        tdSql.execute(
            "insert into src values "
            "('2026-01-01 00:00:00', NULL, NULL) "
            "('2026-01-01 00:00:01', -1, -1.0) "
            "('2026-01-01 00:00:02', 0, 0.0) "
            "('2026-01-01 00:00:03', 5, 5.0) "
            "('2026-01-01 00:00:04', 20, 20.0) "
            "('2026-01-01 00:00:05', 21, 21.0) "
            "('2026-01-01 00:00:06', 7, 5.5)"
        )
        tdSql.execute(
            "create vtable vtb_factorial ("
            "ts timestamp, vn int from src.n, vf double from src.f)"
        )
        expected_vn = [None, -1, 0, 5, 20, 21, 7]
        expected_fn = [None, None, FACT[0], FACT[5], FACT[20], None, FACT[7]]
        expected_vf = [None, -1.0, 0.0, 5.0, 20.0, 21.0, 5.5]
        expected_ff = [None, None, FACT[0], FACT[5], FACT[20], None, FACT[5]]
        self._check_rows(
            "select vn, factorial(vn), vf, factorial(vf) "
            "from vtb_factorial order by ts",
            [
                (vn, fn, vf, ff)
                for vn, fn, vf, ff in zip(
                    expected_vn, expected_fn, expected_vf, expected_ff
                )
            ],
        )

        self._check_rows(
            "select vn from vtb_factorial where factorial(vn) = 120 order by ts",
            [5],
        )
        self._check_rows(
            "select vf from vtb_factorial where factorial(vf) is null order by ts",
            [None, -1.0, 21.0],
        )

        tdSql.execute(
            "create stable vstb (ts timestamp, vn int, vf double) "
            "tags (vid int) virtual 1"
        )
        tdSql.execute(
            "create vtable vchild_factorial (vn from src.n, vf from src.f) "
            "using vstb tags (1)"
        )
        self._check_rows(
            "select vn, factorial(vn), vf, factorial(vf) "
            "from vchild_factorial order by ts",
            [
                (vn, fn, vf, ff)
                for vn, fn, vf, ff in zip(
                    expected_vn, expected_fn, expected_vf, expected_ff
                )
            ],
        )

        self._check_rows(
            "select n, f from src order by ts",
            list(zip(expected_vn, expected_vf)),
        )

    def test_factorial_stream(self):
        """Stream: factorial scalar expressions in sliding trigger streams

        1. Confirm snode availability and create two sliding streams before inserting data.
        2. Wait for both streams' Trigger tasks to be Running.
        3. Verify factorial and NULL propagation for integer and float columns.
        4. Verify PRE_FILTER and pushing row close the final window.

        Catalog:
            - Function:Scalar/Stream

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172500237

        History:
            - 2026-12-25 Added FACTORIAL stream coverage from FS/TS.

        """
        tdStream.ensureSnode()
        self._prepare("factorial_stream")

        tdSql.execute("create table stream_src (ts timestamp, n int, f double)")
        tdSql.execute(
            "create stream s_factorial sliding(10s) from stream_src "
            "into stream_out as "
            "select ts, n, factorial(n) as fn, f, factorial(f) as ff from %%trows"
        )
        tdSql.execute(
            "create stream s_factorial_filter sliding(10s) from stream_src "
            "stream_options(pre_filter(n is not null)) into stream_filter_out as "
            "select ts, factorial(n) as fn from %%trows"
        )
        self._wait_stream_trigger(["s_factorial", "s_factorial_filter"])

        tdSql.execute(
            "insert into stream_src values "
            "('2026-01-01 00:00:00', NULL, NULL) "
            "('2026-01-01 00:00:10', -1, -1.0) "
            "('2026-01-01 00:00:20', 0, 0.0) "
            "('2026-01-01 00:00:30', 5, 5.0) "
            "('2026-01-01 00:00:40', 20, 20.0) "
            "('2026-01-01 00:00:50', 21, 21.0) "
            "('2026-01-01 00:01:00', 7, 5.5)"
        )
        tdSql.execute(
            "insert into stream_src values ('2026-01-01 00:01:10', 6, 6.0)"
        )

        expected_out = [
            (None, None, None, None),
            (-1, -1.0, None, None),
            (0, 0.0, FACT[0], FACT[0]),
            (5, 5.0, FACT[5], FACT[5]),
            (20, 20.0, FACT[20], FACT[20]),
            (21, 21.0, None, None),
            (7, 5.5, FACT[7], FACT[5]),
        ]
        tdSql.checkResultsByFunc(
            "select n, f, fn, ff from stream_out "
            "where ts < '2026-01-01 00:01:10' order by ts",
            lambda: list(tdSql.queryResult) == expected_out,
            retry=120,
        )

        expected_filter = [None, FACT[0], FACT[5], FACT[20], None, FACT[7]]
        tdSql.checkResultsByFunc(
            "select fn from stream_filter_out "
            "where ts < '2026-01-01 00:01:10' order by ts",
            lambda: [row[0] for row in tdSql.queryResult] == expected_filter,
            retry=120,
        )

        tdSql.checkResultsByFunc(
            "select count(*) from stream_out where ts < '2026-01-01 00:01:10'",
            lambda: tdSql.getData(0, 0) == 7,
            retry=120,
        )
        tdSql.checkResultsByFunc(
            "select count(*) from stream_filter_out where ts < '2026-01-01 00:01:10'",
            lambda: tdSql.getData(0, 0) == 6,
            retry=120,
        )

        tdSql.query(
            "select stream_name, status from information_schema.ins_streams "
            "where stream_name in ('s_factorial', 's_factorial_filter') "
            "order by stream_name"
        )
        tdSql.checkRows(2)
        for row in range(2):
            tdSql.checkData(row, 1, "Running")

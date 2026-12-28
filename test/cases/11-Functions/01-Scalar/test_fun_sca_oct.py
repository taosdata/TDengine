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

from new_test_framework.utils import tdLog, tdSql
from taos import new_bind_params

import math


def to_uint64(value):
    """Wrap a signed integer into its unsigned 64-bit two's complement form."""
    return value & 0xFFFFFFFFFFFFFFFF


def octal(value):
    """Reference OCT(): unsigned 64-bit octal digits, never a sign."""
    return oct(to_uint64(value))[2:]


def round_half_away(value):
    """MySQL's approximate-value to integer conversion: nearest, half away from zero."""
    if value >= 0:
        return int(math.floor(value + 0.5))
    return -int(math.floor(-value + 0.5))


def octal_of_float(value):
    """Reference OCT() for FLOAT/DOUBLE/DECIMAL arguments."""
    return octal(round_half_away(value))


class TestFunScalarOct:
    """oct(expr) coverage."""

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

    def test_oct_constants(self):
        """Scalar: oct constants and 64-bit two's complement semantics

        1. Cover zero, the single-digit range and the base-8 carry boundary.
        2. Cover signed integer boundaries including INT64_MIN and INT64_MAX.
        3. Cover negative values wrapped into unsigned 64-bit octal.
        4. Cover unsigned BIGINT values above INT64_MAX.
        5. Verify the result metadata type is VARCHAR and the width bound is 22.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-04 Added OCT constant coverage from FS/TS.

        """
        samples = (
            ("oct(0)", octal(0)),
            ("oct(1)", octal(1)),
            ("oct(7)", octal(7)),
            ("oct(8)", octal(8)),
            ("oct(12)", octal(12)),
            ("oct(20)", octal(20)),
            ("oct(1024)", octal(1024)),
            ("oct(cast(2147483647 as int))", octal(2147483647)),
            ("oct(cast(9223372036854775807 as bigint))", octal(9223372036854775807)),
            ("oct(cast(-9223372036854775808 as bigint))", octal(-9223372036854775808)),
            ("oct(-1)", octal(-1)),
            ("oct(-2)", octal(-2)),
            ("oct(cast(18446744073709551615 as bigint unsigned))", octal(18446744073709551615)),
            ("oct(cast(9223372036854775808 as bigint unsigned))", octal(9223372036854775808)),
        )
        for sql, expected in samples:
            self._check_scalar(sql, expected)

        # OCT is CONV(N,10,8); a positive from_base makes the result 22 octal
        # digits at most, which is exactly the declared VARCHAR width. Pin the
        # bound here so a change to OCT_MAX_DIGITS cannot pass silently.
        assert octal(-1) == "1777777777777777777777"
        assert len(octal(-1)) == 22
        assert len(octal(-9223372036854775808)) == 22

        tdSql.query("select oct(12)")
        assert tdSql.checkDataType(0, 0, "VARCHAR")

    def test_oct_numeric_types(self):
        """Scalar: oct integer, bool, float, double and decimal conversions

        1. Cover every signed integer column type, including negative values.
        2. Cover every unsigned integer column type via zero extension.
        3. Cover BOOL TRUE/FALSE.
        4. Cover FLOAT/DOUBLE rounding half away from zero.
        5. Cover DECIMAL rounding and the BIGINT range limit.
        6. Cover NaN, +/-Inf and out-of-range values returning NULL.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-04 Added OCT numeric type coverage from FS/TS.

        """
        self._prepare("oct_types")

        tdSql.execute("create table t_signed (ts timestamp, ti tinyint, si smallint, i int, bi bigint)")
        tdSql.execute("insert into t_signed values (1000,-1,-1,-1,-1)(2000,0,0,0,0)(3000,7,7,7,7)")
        tdSql.query("select oct(ti), oct(si), oct(i), oct(bi) from t_signed order by ts")
        tdSql.checkRows(3)
        for col in range(4):
            tdSql.checkData(0, col, octal(-1))
            tdSql.checkData(1, col, "0")
            tdSql.checkData(2, col, "7")

        tdSql.execute(
            "create table t_unsigned (ts timestamp, uti tinyint unsigned, "
            "usi smallint unsigned, ui int unsigned, ubi bigint unsigned)"
        )
        tdSql.execute(
            "insert into t_unsigned values (1000,255,65535,4294967295,18446744073709551615)"
        )
        tdSql.query("select oct(uti), oct(usi), oct(ui), oct(ubi) from t_unsigned")
        tdSql.checkRows(1)
        for col, value in enumerate((255, 65535, 4294967295, 18446744073709551615)):
            tdSql.checkData(0, col, octal(value))

        tdSql.execute("create table t_bool (ts timestamp, b bool)")
        tdSql.execute("insert into t_bool values (1000,true)(2000,false)")
        tdSql.query("select oct(b) from t_bool order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, "1")
        tdSql.checkData(1, 0, "0")
        self._check_scalar("select oct(true)", "1")
        self._check_scalar("select oct(false)", "0")

        float_samples = (
            ("16.5", "21"),
            ("16.4", "20"),
            ("2.5", "3"),
            ("2.4", "2"),
            ("-2.5", "1777777777777777777775"),
            ("-0.4", "0"),
            ("0.5", "1"),
        )
        for value, expected in float_samples:
            assert expected == octal_of_float(float(value))
            self._check_scalar(f"select oct(cast({value} as float))", expected)
            self._check_scalar(f"select oct(cast({value} as double))", expected)

        tdSql.execute("create table t_float (ts timestamp, f float, d double)")
        tdSql.execute(
            "insert into t_float values "
            + "".join(f"({1000 + idx},{value},{value})" for idx, (value, _) in enumerate(float_samples))
        )
        tdSql.query("select oct(f), oct(d) from t_float order by ts")
        tdSql.checkRows(len(float_samples))
        for row, (_, expected) in enumerate(float_samples):
            tdSql.checkData(row, 0, expected)
            tdSql.checkData(row, 1, expected)

        for sql in (
            "select oct(1e308)",
            "select oct(-1e308)",
            "select oct(1e19)",
            "select oct(-1e19)",
            "select oct(cast(1e308 as float))",
        ):
            self._check_scalar(sql, None)

        tdSql.execute("create table t_special (ts timestamp, f float, d double)")
        statement = self.conn.statement("insert into t_special values (?, ?, ?)")
        try:
            for ts, fv, dv in (
                (1000, float("inf"), float("nan")),
                (2000, float("-inf"), float("inf")),
                (3000, float("nan"), float("-inf")),
                (4000, 8.0, 8.0),
            ):
                params = new_bind_params(3)
                params[0].timestamp(ts)
                params[1].float(fv)
                params[2].double(dv)
                statement.bind_param(params)
                statement.execute()
        finally:
            statement.close()

        tdSql.query("select oct(f), oct(d) from t_special order by ts")
        tdSql.checkRows(4)
        for row in range(3):
            tdSql.checkData(row, 0, None)
            tdSql.checkData(row, 1, None)
        # The fourth row carries the only finite sample (8.0), so it is the only
        # non-NULL result.
        tdSql.checkData(3, 0, octal(8))
        tdSql.checkData(3, 1, octal(8))

        # octal_of_float mirrors the half-away-from-zero rule. The implementation
        # inspects only the first fractional digit for DECIMAL, which agrees with it
        # for every one-decimal-place sample below.
        decimal_samples = (
            ("cast(2.5 as decimal(5,1))", octal_of_float(2.5)),
            ("cast(2.4 as decimal(5,1))", octal_of_float(2.4)),
            ("cast(-2.5 as decimal(5,1))", octal_of_float(-2.5)),
            ("cast(0 as decimal(5,1))", octal_of_float(0)),
            ("cast(16.5 as decimal(5,1))", octal_of_float(16.5)),
        )
        for expr, expected in decimal_samples:
            self._check_scalar(f"select oct({expr})", expected)

        # A DECIMAL that does not fit the BIGINT range cannot be normalized to an
        # integer, so OCT degrades to NULL rather than saturating like a text
        # argument does. This pins the "BIGINT range limit" half of the coverage.
        self._check_scalar("select oct(cast('9223372036854775808' as decimal(38,0)))", None)

    def test_oct_string_implicit(self):
        """Scalar: oct VARCHAR and NCHAR implicit conversion to a number

        1. Cover a plain decimal string, which is parsed then converted.
        2. Cover a trailing non-digit suffix, which terminates parsing.
        3. Cover an unparseable string and the empty string, both yielding 0.
        4. Cover leading blanks and an explicit plus sign.
        5. Cover integer-part overflow saturating to the BIGINT bounds.
        6. Cover the NCHAR equivalents of the cases above.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-04 Added OCT string coverage from FS/TS.

        """
        # Each expected value is derived from the integer that strtoll yields for the
        # literal, so the table states the parse contract instead of restating octal
        # digits by hand.
        samples = (
            ("'20'", octal(20)),
            ("'12'", octal(12)),
            ("'12abc'", octal(12)),
            ("'abc'", octal(0)),
            ("''", octal(0)),
            ("'  12'", octal(12)),
            ("'+10'", octal(10)),
            ("'-1'", octal(-1)),
            ("'99999999999999999999999'", octal(9223372036854775807)),
            ("'-99999999999999999999999'", octal(-9223372036854775808)),
        )
        for literal, expected in samples:
            self._check_scalar(f"select oct({literal})", expected)
            self._check_scalar(f"select oct(cast({literal} as nchar(64)))", expected)

        # strtoll saturates at INT64_MAX, so a decimal string above the signed range
        # renders INT64_MAX in octal (21 sevens) rather than wrapping to UINT64_MAX.
        # This matches BIT_COUNT by design and differs from MySQL CONV, which parses
        # the same string as an unsigned 64-bit value.
        self._check_scalar("select oct('18446744073709551615')", octal(9223372036854775807))

    def test_oct_timestamp(self):
        """Scalar: oct timestamp numeric context

        1. Render the timestamp as YYYYMMDDHHMMSS in the session time zone.
        2. Verify the octal result matches the reference derivation.
        3. Verify the column form agrees with the literal form.
        4. Verify the literal is stable across explicit UTC and Asia/Shanghai sessions.
        5. Verify a timestamp beyond year 9999 degrades to NULL.
        6. Verify one epoch tick renders different digits per session time zone.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-04 Added OCT timestamp coverage from FS/TS.

        """
        self._prepare("oct_ts")

        # 2026-11-23 15:45:22 -> 20261123154522 -> 446655103061132 in octal.
        self._check_scalar(
            "select oct(cast('2026-11-23 15:45:22' as timestamp))",
            octal(20261123154522),
        )
        assert octal(20261123154522) == "446655103061132"

        # 253402300800000 ms is 10000-01-01 UTC. A year beyond 9999 cannot be
        # rendered as YYYYMMDDHHMMSS, so bitCountTimestampToInt64 reports failure
        # and OCT degrades that row to NULL rather than wrapping or erroring.
        self._check_scalar("select oct(cast(253402300800000 as timestamp))", None)

        tdSql.execute("create table t_ts (ts timestamp, t timestamp)")
        tdSql.execute("insert into t_ts values (1000, '2025-06-16 04:00:00')")
        tdSql.query("select oct(t), oct(cast('2025-06-16 04:00:00' as timestamp)) from t_ts")
        tdSql.checkRows(1)
        # Both sides round-trip through the session time zone, so the column form
        # must agree with the literal form in every configured zone.
        assert tdSql.getData(0, 0) == tdSql.getData(0, 1)

        # Render the same literal under two zones: a UTC-only implementation would
        # pass the earlier same-zone round-trip assertions but fail here, because it
        # would shift the wall-clock digits away from 20261123154522 in Asia/Shanghai.
        # 2026-11-23 is a Monday and 15:45 is not a DST transition point, and China
        # has observed no DST since 1991, so the expected digits are zone-invariant.
        tdSql.execute("set timezone 'UTC'")
        self._check_scalar(
            "select oct(cast('2026-11-23 15:45:22' as timestamp))",
            octal(20261123154522),
        )
        tdSql.execute("set timezone 'Asia/Shanghai'")
        self._check_scalar(
            "select oct(cast('2026-11-23 15:45:22' as timestamp))",
            octal(20261123154522),
        )
        # A zone-invariant epoch input closes the gap left by the wall-clock text
        # above: tick 1 renders as 19700101000000 in UTC but 19700101080000 in
        # Asia/Shanghai, so an implementation that ignores the session zone for
        # both parsing and rendering cannot satisfy both expectations.
        self._check_scalar("select oct(cast(1 as timestamp))", octal(19700101080000))
        tdSql.execute("set timezone 'UTC'")
        self._check_scalar("select oct(cast(1 as timestamp))", octal(19700101000000))

    def test_oct_null_and_rejected_types(self):
        """Scalar: oct NULL propagation and rejected argument types

        1. Cover a NULL literal and a NULL column value.
        2. Cover VARBINARY, BLOB, MEDIUMBLOB, JSON and GEOMETRY rejected at translate time.
        3. Cover a wrong argument count.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-04 Added OCT NULL and type-rejection coverage from FS/TS.

        """
        self._prepare("oct_reject")

        self._check_scalar("select oct(null)", None)
        tdSql.execute("create table t_null (ts timestamp, i int)")
        tdSql.execute("insert into t_null values (1000, null)")
        tdSql.query("select oct(i) from t_null")
        tdSql.checkData(0, 0, None)

        # Two distinct translate-time errors: a disallowed argument type yields
        # TSDB_CODE_FUNC_FUNTION_PARA_TYPE (0x2802), a wrong argument count yields
        # TSDB_CODE_FUNC_FUNTION_PARA_NUM (0x2801). tdSql.error masks the expected
        # value to the low 16 bits, so the bare codes match.
        #
        # JSON must be produced by to_json() instead of cast(... as json): the
        # expression tree is translated post-order, so the inner cast runs first
        # and translateCast rejects a JSON target unconditionally with
        # TSDB_CODE_FUNC_FUNTION_ERROR (0x2800) before OCT's whitelist is consulted.
        # The blob family is reachable through a cast because translateCast lets an
        # IS_STR_DATA_BLOB target through, so the rejection below really is OCT's.
        for sql in (
            "select oct(cast('AB' as varbinary))",
            "select oct(cast('ABCD' as blob))",
            "select oct(cast('ABCD' as mediumblob))",
            "select oct(to_json('{\"a\":1}'))",
            "select oct(st_makepoint(1, 2))",
        ):
            tdSql.error(sql, expectedErrno=0x2802)

        for sql in ("select oct()", "select oct(1, 2)"):
            tdSql.error(sql, expectedErrno=0x2801)

    def test_oct_over_tables(self):
        """Scalar: oct over stable, subtable, tag columns and in filters

        1. Cover a stable scan across two subtables including a NULL value.
        2. Cover tag columns, which use the same normalization.
        3. Cover NCHAR tag values.
        4. Cover OCT inside WHERE.
        5. Cover OCT as the outer layer of a pipeline aggregate.
        6. Cover OCT over a GROUP BY aggregate on a tag key.
        7. Cover OCT nested inside another OCT.
        8. Cover OCT in both levels of a nested subquery.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-04 Added OCT table-context coverage from FS/TS.

        """
        self._prepare("oct_tables")

        tdSql.execute(
            "create stable st (ts timestamp, v int) tags (region int, label nchar(16))"
        )
        tdSql.execute("create table ct1 using st tags (8, '20')")
        tdSql.execute("insert into ct1 values (1000, 12)(2000, -1)(3000, null)")
        tdSql.execute("create table ct2 using st tags (64, '8')")
        tdSql.execute("insert into ct2 values (1000, 1024)(2000, 20)")

        # ct1 and ct2 both start at ts 1000, so ts alone is not a total order and no
        # ts-only sort can put every ct1 row before every ct2 row. Order by the table
        # name first to make the expected sequence deterministic.
        tdSql.query("select oct(v) from st order by tbname, ts")
        tdSql.checkRows(5)
        tdSql.checkData(0, 0, octal(12))
        tdSql.checkData(1, 0, octal(-1))
        tdSql.checkData(2, 0, None)
        tdSql.checkData(3, 0, octal(1024))
        tdSql.checkData(4, 0, octal(20))

        # Tag columns go through the same normalization as regular columns.
        results = {row[0] for row in tdSql.getResult("select distinct oct(region) from st")}
        assert results == {octal(8), octal(64)}, f"tag results: {results}"

        tdSql.query("select oct(label) from ct2 limit 1")
        tdSql.checkData(0, 0, octal(8))

        tdSql.query(f"select count(*) from st where oct(v) = '{octal(12)}'")
        tdSql.checkData(0, 0, 1)

        tdSql.query("select first(v), oct(first(v)) from ct1")
        tdSql.checkData(0, 1, octal(12))

        # GROUP BY context: OCT wraps the per-group aggregate and the group key
        # orders the partitions deterministically. ct1 carries region 8 with values
        # 12, -1 and NULL, so its max is 12; ct2 carries region 64 with values 1024
        # and 20, so its max is 1024. MAX skips NULL, it does not propagate it.
        tdSql.query("select region, oct(max(v)) from st group by region order by region")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 8)
        tdSql.checkData(0, 1, octal(12))
        tdSql.checkData(1, 0, 64)
        tdSql.checkData(1, 1, octal(1024))

        tdSql.query("select oct(oct(v)) from ct1 where v = 12")
        tdSql.checkData(0, 0, octal(14))

        # The inner query exposes OCT's result as column o; the outer query filters on
        # it rather than re-applying OCT, so this pins subquery output usability.
        tdSql.query(
            f"select * from (select oct(v) as o from ct1 where v is not null) where o = '{octal(12)}'"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, octal(12))

    def test_oct_nesting_rules(self):
        """Scalar: oct nesting and coexistence rules

        1. Verify OCT as the outer layer of an aggregate: OCT(SUM(v)).
        2. Verify OCT as the inner layer of an aggregate: COUNT(OCT(v)).
        3. Verify OCT coexists with a pipeline aggregate that anchors rows.
        4. Verify OCT cannot coexist with only non-pipeline aggregates.
        5. Verify OCT cannot coexist with a non-pipeline selection function.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-04 Added OCT nesting-rule coverage from FS/TS.

        """
        self._prepare("oct_nesting")

        tdSql.execute("create table t_n (ts timestamp, v int)")
        tdSql.execute("insert into t_n values (1000, 12)(2000, 20)")

        # OCT as the outer layer: the scalar consumes the aggregate result.
        tdSql.query("select oct(sum(v)) from t_n")
        tdSql.checkData(0, 0, octal(32))

        # OCT as the inner layer of an aggregate. COUNT accepts any argument
        # type, so this exercises the nesting rule alone; SUM would additionally
        # reject the VARCHAR result and conflate two unrelated constraints.
        tdSql.query("select count(oct(v)) from t_n")
        tdSql.checkData(0, 0, 2)

        # A pipeline aggregate supplies the row anchor, so coexistence is legal.
        # MAX is N->1, so the scalar is post-processed on the single anchored row:
        # the recorded reference result for "select abs(voltage), max(voltage)" over
        # a five-row table in resource/ans/func_coexist_rules.csv is one row whose
        # scalar column equals the aggregate column. t_n holds (1000, 12)(2000, 20),
        # so the anchor row carries v = 20 and OCT renders it as octal(20).
        tdSql.query("select oct(v), max(v) from t_n")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, octal(20))
        tdSql.checkData(0, 1, 20)

        # Only non-pipeline aggregates leave the scalar without a row anchor.
        tdSql.error("select oct(v), sum(v) from t_n")

        # Non-pipeline selection functions cannot coexist with a scalar. The
        # histogram call uses the documented 4-argument user_input form so the
        # failure comes from the coexistence rule, not from a bad signature.
        tdSql.error(
            "select oct(v), histogram(v, 'user_input', '[1, 3, 5, 7]', 0) from t_n"
        )

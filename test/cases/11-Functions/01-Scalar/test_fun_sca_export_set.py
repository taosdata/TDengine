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


def expected_set(bits, on, off, separator=",", number_of_bits=64):
    """Reference implementation: low bit first, clipped to 64 bits."""
    mask = bits & 0xFFFFFFFFFFFFFFFF
    n = min(number_of_bits & 0xFFFFFFFFFFFFFFFF, 64)
    return separator.join(on if (mask >> i) & 1 else off for i in range(n))


class TestFunScalarExportSet:
    """export_set(bits, on, off[, separator[, number_of_bits]]) coverage."""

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

    def test_export_set_basic(self):
        """Scalar: export_set bit order, optional parameters and bit patterns

        1. Cover 3, 4 and 5 parameter forms.
        2. Verify the low bit is emitted first and items are separator joined.
        3. Cover negative and unsigned 64-bit bit patterns.
        4. Cover numeric and string bits conversions.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172779084

        History:
            - 2026-12-03 Codex Added EXPORT_SET basic coverage from FS.

        """
        self._prepare("export_set_basic")

        # 5 parameters, low bit first.
        self._check_scalar("export_set(5,'Y','N',',',4)", "Y,N,Y,N")
        self._check_scalar("export_set(6,'1','0',',',10)", "0,1,1,0,0,0,0,0,0,0")
        self._check_scalar("export_set(0,'Y','N',',',1)", "N")
        self._check_scalar("export_set(0,'Y','N',',',0)", "")

        # 3 and 4 parameters default to 64 and to the comma separator.
        self._check_scalar("export_set(5,'Y','N')", expected_set(5, "Y", "N"))
        self._check_scalar("export_set(5,'Y','N',',')", expected_set(5, "Y", "N"))
        self._check_scalar("select length(export_set(5,'Y','N'))", 127)
        self._check_scalar("select length(export_set(5,'Y','N',','))", 127)

        # Custom separators.
        self._check_scalar("export_set(5,'Y','N','|',4)", "Y|N|Y|N")
        self._check_scalar("export_set(5,'Y','N','::',3)", "Y::N::Y")
        self._check_scalar("export_set(5,'Y','N','',4)", "YNYN")

        # Negative bits use the 64-bit two's complement pattern.
        self._check_scalar("export_set(-1,'Y','N',',',4)", "Y,Y,Y,Y")
        self._check_scalar("export_set(-2,'Y','N',',',4)", "N,Y,Y,Y")
        self._check_scalar("export_set(-9223372036854775807 - 1,'Y','N',',',4)", "N,N,N,N")
        self._check_scalar(
            "export_set(cast(18446744073709551615 as bigint unsigned),'Y','N',',',4)",
            "Y,Y,Y,Y",
        )

        # String bits take the decimal integer prefix.
        self._check_scalar("export_set('5','Y','N',',',4)", "Y,N,Y,N")
        self._check_scalar("export_set('12abc','Y','N',',',4)", "N,N,Y,Y")
        self._check_scalar("export_set('abc','Y','N',',',4)", "N,N,N,N")
        self._check_scalar("export_set('', 'Y','N',',',4)", "N,N,N,N")
        self._check_scalar("export_set('5.9','Y','N',',',4)", "Y,N,Y,N")
        self._check_scalar("export_set('  -2x','Y','N',',',4)", "N,Y,Y,Y")

        # Numeric bits round half away from zero before the bit test.
        self._check_scalar("export_set(5.9,'Y','N',',',4)", "N,Y,Y,N")
        self._check_scalar("export_set(2.5,'Y','N',',',3)", "Y,Y,N")
        self._check_scalar("export_set(-2.5,'Y','N',',',3)", "Y,N,Y")
        self._check_scalar("export_set(true,'Y','N',',',2)", "Y,N")
        self._check_scalar("export_set(false,'Y','N',',',2)", "N,N")
        self._check_scalar("export_set(cast(6 as decimal(10,1)),'Y','N',',',4)", "N,Y,Y,N")
        self._check_scalar("export_set(cast(5.5 as decimal(10,1)),'Y','N',',',4)", "N,Y,Y,N")

    def test_export_set_number_of_bits(self):
        """Scalar: export_set number_of_bits boundaries

        1. Cover 0, 1, 63, 64 and values above 64.
        2. Cover negative integers and negative tiny decimals.
        3. Cover FLOAT, DECIMAL and string number_of_bits conversions.
        4. Cover NULL number_of_bits.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172779084

        History:
            - 2026-12-03 Codex Added EXPORT_SET number_of_bits coverage from FS.

        """
        self._prepare("export_set_nbits")

        self._check_scalar("export_set(1,'Y','N',',',0)", "")
        self._check_scalar("export_set(1,'Y','N',',',1)", "Y")
        self._check_scalar("export_set(1,'Y','N',',',63)", expected_set(1, "Y", "N", number_of_bits=63))
        self._check_scalar("export_set(1,'Y','N',',',64)", expected_set(1, "Y", "N", number_of_bits=64))
        self._check_scalar("export_set(1,'Y','N',',',65)", expected_set(1, "Y", "N", number_of_bits=64))
        self._check_scalar("export_set(1,'Y','N',',',100)", expected_set(1, "Y", "N", number_of_bits=64))
        self._check_scalar(
            "export_set(1,'Y','N',',',cast(18446744073709551615 as bigint unsigned))",
            expected_set(1, "Y", "N", number_of_bits=64),
        )

        # Negative integers are reinterpreted as unsigned and clipped to 64.
        for nbits in ("-1", "-100", "-4.9"):
            self._check_scalar(
                f"export_set(1,'Y','N',',',{nbits})",
                expected_set(1, "Y", "N", number_of_bits=64),
            )

        # Negative tiny decimals round to zero and return the empty string.
        for nbits in ("-0.4", "-0.0", "'-0.4'"):
            self._check_scalar(f"export_set(1,'Y','N',',',{nbits})", "")

        # Non-numeric strings parse to zero.
        self._check_scalar("export_set(5,'Y','N',',','abc')", "")
        self._check_scalar("export_set(5,'Y','N',',','')", "")

        # Positive fractional and string values.
        self._check_scalar("export_set(5,'Y','N',',',4.5)", "Y,N,Y,N,N")
        self._check_scalar("export_set(5,'Y','N',',','4')", "Y,N,Y,N")
        self._check_scalar("export_set(5,'Y','N',',','4.9')", "Y,N,Y,N")

        # N=0 wins over the empty/absent items, but NULL still propagates.
        self._check_scalar("export_set(5,'','',',',0)", "")

        # number_of_bits may be a column and applies per row.
        tdSql.execute("create table t_nbits (ts timestamp, b int, n int)")
        tdSql.execute("insert into t_nbits values (1000,5,0)(2000,5,4)(3000,5,NULL)")
        tdSql.query("select export_set(b,'Y','N',',',n) from t_nbits order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "")
        tdSql.checkData(1, 0, "Y,N,Y,N")
        tdSql.checkData(2, 0, None)

    def test_export_set_null_and_empty(self):
        """Scalar: export_set NULL propagation and empty string parameters

        1. Cover NULL in every parameter position.
        2. Cover multiple NULL parameters.
        3. Cover empty on/off/separator values.
        4. Verify N=0 combined with NULL still returns NULL.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172779084

        History:
            - 2026-12-03 Codex Added EXPORT_SET NULL and empty string coverage from FS.

        """
        self._prepare("export_set_null")

        self._check_scalar("export_set(NULL,'Y','N',',',4)", None)
        self._check_scalar("export_set(5,NULL,'N',',',4)", None)
        self._check_scalar("export_set(5,'Y',NULL,',',4)", None)
        self._check_scalar("export_set(5,'Y','N',NULL,4)", None)
        self._check_scalar("export_set(5,'Y','N',',',NULL)", None)
        self._check_scalar("export_set(NULL,'Y','N',NULL,0)", None)

        self._check_scalar("export_set(5,'','',',',3)", ",,")
        self._check_scalar("export_set(5,'','','',3)", "")
        self._check_scalar("export_set(5,'Y','N','',0)", "")

        # Table driven NULL checks across rows.
        tdSql.execute("create table t_null (ts timestamp, b int, s varchar(8))")
        tdSql.execute("insert into t_null values (1000,5,'Y')(2000,NULL,'Y')(3000,5,NULL)")
        tdSql.query("select export_set(b,'Y',s,',',4) from t_null order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "Y,Y,Y,Y")
        tdSql.checkData(1, 0, None)
        tdSql.checkData(2, 0, None)

    def test_export_set_types_and_nchar(self):
        """Scalar: export_set result type and VARCHAR/NCHAR promotion

        1. Verify VARCHAR results stay VARCHAR.
        2. Verify any NCHAR parameter promotes the result to NCHAR.
        3. Cover NCHAR bits and number_of_bits.
        4. Verify the mixed VARCHAR/NCHAR decoding path.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172779084

        History:
            - 2026-12-03 Codex Added EXPORT_SET NCHAR coverage from FS.

        """
        self._prepare("export_set_types")

        tdSql.query("select export_set(5,'Y','N',',',4)")
        assert tdSql.checkDataType(0, 0, "VARCHAR")

        self._check_scalar(
            "export_set(5,cast('开' as nchar(2)),cast('关' as nchar(2)),cast(',' as nchar(2)),4)",
            "开,关,开,关",
        )
        tdSql.query(
            "select export_set(5,cast('开' as nchar(2)),cast('关' as nchar(2)),cast(',' as nchar(2)),4)"
        )
        assert tdSql.checkDataType(0, 0, "NCHAR")

        # A VARCHAR parameter promoted into an NCHAR result is decoded first.
        self._check_scalar(
            "export_set(5,'开',cast('关' as nchar(2)),cast(',' as nchar(2)),4)",
            "开,关,开,关",
        )

        # A 3-parameter NCHAR result uses the implicit comma separator, which
        # must also be emitted as UCS-4LE.
        self._check_scalar(
            "export_set(5,cast('开' as nchar(2)),cast('关' as nchar(2)))",
            expected_set(5, "开", "关"),
        )

        # NCHAR bits and number_of_bits do not change the result type.
        self._check_scalar("export_set(cast('5' as nchar(2)),'Y','N',',',4)", "Y,N,Y,N")
        self._check_scalar("export_set(5,'Y','N',',',cast('4' as nchar(2)))", "Y,N,Y,N")
        tdSql.query("select export_set(cast('5' as nchar(2)),'Y','N',',',4)")
        assert tdSql.checkDataType(0, 0, "VARCHAR")

        # NCHAR bit patterns are parsed from their UCS-4 code points: only the
        # ASCII prefix counts and the first non-ASCII code point stops the scan.
        self._check_scalar("export_set(cast('５' as nchar(1)),'Y','N',',',4)", "N,N,N,N")
        self._check_scalar("export_set(cast('5５' as nchar(2)),'Y','N',',',4)", "Y,N,Y,N")
        self._check_scalar("export_set(cast('  -2' as nchar(4)),'Y','N',',',4)", "N,Y,Y,Y")

        # NCHAR bits and number_of_bits read from columns: the payload follows
        # the two-byte length header at arbitrary offsets and must be parsed
        # without assuming 4-byte alignment.
        tdSql.execute("create table t_nchar (ts timestamp, b nchar(8), n nchar(8))")
        tdSql.execute("insert into t_nchar values (1000,'5','4')(2000,'12abc','2')(3000,'-2','0')")
        tdSql.query("select export_set(b,'Y','N',',',n) from t_nchar order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "Y,N,Y,N")
        tdSql.checkData(1, 0, "N,N")
        tdSql.checkData(2, 0, "")

        # Empty NCHAR values are valid, not NULL.
        self._check_scalar(
            "export_set(5,cast('' as nchar(2)),cast('' as nchar(2)),cast(',' as nchar(2)),3)", ",,"
        )

        # N=0 returns the empty string before any VARCHAR->NCHAR decode, so an
        # invalid encoding in on/off/separator must not raise an error.
        self._check_scalar(
            "export_set(5,char(255),cast('关' as nchar(2)),cast(',' as nchar(2)),0)", ""
        )
        # With a non-zero N the same invalid encoding is still reported.
        tdSql.error(
            "select export_set(5,char(255),cast('关' as nchar(2)),cast(',' as nchar(2)),4)",
            expectedErrno=0x80003251,
            expectErrInfo="Failed to convert between VARCHAR and NCHAR",
            fullMatched=False,
        )

    def test_export_set_table_contexts(self):
        """Scalar: export_set in projections, filters and grouping

        1. Verify per-row calculation over a table column.
        2. Use export_set in WHERE, GROUP BY, ORDER BY and CASE WHEN.
        3. Verify the result is usable as an aggregate argument.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172779084

        History:
            - 2026-12-03 Codex Added EXPORT_SET query context coverage from FS.

        """
        self._prepare("export_set_ctx")

        tdSql.execute(
            "create stable meters (ts timestamp, current float, voltage int, phase float) "
            "tags (location binary(64), groupId int)"
        )
        tdSql.execute(
            "insert into d1001 using meters tags ('Beijing.Chaoyang', 2) "
            "values ('2018-10-03 14:38:05', 10.3, 219, 0.31)"
        )
        tdSql.execute(
            "insert into d1002 using meters tags ('Beijing.Haidian', 3) "
            "values ('2018-10-03 14:38:15', 12.6, 220, 0.33)"
        )
        tdSql.execute(
            "insert into d1003 using meters tags ('Beijing.Haidian', 3) "
            "values ('2018-10-03 14:38:25', 11.1, 225, 0.35)"
        )

        tdSql.query(
            "select voltage, export_set(voltage,'1','0','',4) as low4 from meters order by ts"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 219)
        tdSql.checkData(0, 1, "1101")
        tdSql.checkData(1, 0, 220)
        tdSql.checkData(1, 1, "0011")
        tdSql.checkData(2, 0, 225)
        tdSql.checkData(2, 1, "1000")

        tdSql.query(
            "select location, voltage, export_set(voltage,'告警','正常',',',2) as flags "
            "from meters order by ts"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 2, "告警,告警")
        tdSql.checkData(1, 2, "正常,正常")
        tdSql.checkData(2, 2, "告警,正常")

        tdSql.query("select ts, voltage from meters where export_set(voltage,'1','0','',4) = '1101'")
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, 219)

        tdSql.query(
            "select export_set(voltage,'1','0',',',3) as flags, count(*) as cnt "
            "from meters group by flags order by flags"
        )
        tdSql.checkRows(3)

        tdSql.query(
            "select case when export_set(voltage,'1','0','',1) = '1' then 'odd' else 'even' end "
            "from meters order by ts"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "odd")
        tdSql.checkData(1, 0, "even")
        tdSql.checkData(2, 0, "odd")

        self._check_scalar(
            "select count(*) from meters where export_set(voltage,'1','0','',4) like '11%'", 1
        )

    def test_export_set_errors(self):
        """Scalar: export_set parameter count, type and length errors

        1. Cover fewer than 3 and more than 5 parameters.
        2. Cover non-string on/off/separator.
        3. Cover unsupported bits types.
        4. Cover a result longer than the maximum column length.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172779084

        History:
            - 2026-12-03 Codex Added EXPORT_SET error coverage from FS.

        """
        self._prepare("export_set_err")

        num_message = "Invalid number of parameters : export_set"
        type_message = "Invalid parameter data type : export_set"
        tdSql.error(
            "select export_set(5,'Y')",
            expectedErrno=0x80002801,
            expectErrInfo=num_message,
            fullMatched=False,
        )
        tdSql.error(
            "select export_set(5,'Y','N',',',4,'x')",
            expectedErrno=0x80002801,
            expectErrInfo=num_message,
            fullMatched=False,
        )
        tdSql.error(
            "select export_set(5,1,0)",
            expectedErrno=0x80002802,
            expectErrInfo=type_message,
            fullMatched=False,
        )
        tdSql.error(
            "select export_set(5,'Y','N',4)",
            expectedErrno=0x80002802,
            expectErrInfo=type_message,
            fullMatched=False,
        )
        tdSql.error(
            "select export_set(cast('2020-01-01 00:00:00' as timestamp),'Y','N')",
            expectedErrno=0x80002802,
            expectErrInfo=type_message,
            fullMatched=False,
        )
        tdSql.error(
            "select export_set(cast('abcd' as varbinary),'Y','N')",
            expectedErrno=0x80002802,
            expectErrInfo=type_message,
            fullMatched=False,
        )
        tdSql.error(
            "select export_set(5,'Y','N',',',cast('abcd' as varbinary))",
            expectedErrno=0x80002802,
            expectErrInfo=type_message,
            fullMatched=False,
        )
        tdSql.error(
            "select export_set(1, repeat('a', 65500), 'N', ',', 64)",
            expectedErrno=0x8000070B,
            expectErrInfo="Query buffer limit has reached",
            fullMatched=False,
        )

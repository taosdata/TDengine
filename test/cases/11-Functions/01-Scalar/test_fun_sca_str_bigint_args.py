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


class TestFunScaStrBigintArgs:

    def setup_class(cls):
        cls.replicaVar = 1
        tdLog.debug(f"start to execute {__file__}")

    def test_fun_sca_str_bigint_args(self):
        """ Fun: substr()/substring_index()/mask_partial() BIGINT arguments

        The position/length/count arguments of these functions are documented as
        integers but are carried as BIGINT. Reading them into a 32-bit variable made
        2^32 + N behave like N and made values with the low 32 bits >= 2^31 behave as
        negative, returning a wrong string with no error.

        1. substr() position past INT32_MAX returns an empty string
        2. substr() length past INT32_MAX returns the rest of the string
        3. substring_index() count past INT32_MAX returns the whole string
        4. mask_partial() prefix/suffix length past INT32_MAX masks the whole string
        5. NCHAR input keeps the same semantics (32-bit length times 4 bytes overflowed)
        6. Values taken from a column, not only from query constants

        Since: v3.5.0.0

        Labels: common,ci,functional

        Jira: None

        History:
            - 2026-12-17 Created for issue #35808
        """
        tdSql.execute("drop database if exists db_str_bigint")
        tdSql.execute("create database db_str_bigint")
        tdSql.execute("use db_str_bigint")

        # 1. substr() position beyond the string, including values that used to wrap
        #    around into position 1 (2^32 + 1) or into a negative position (2^31).
        for pos in ("11", "4294967297", "2147483648"):
            tdSql.query(f"select substr('abcdefghij', {pos})")
            tdSql.checkData(0, 0, "")

        # A negative position that is further back than the string length selects from
        # the start, which is also what an out-of-range negative BIGINT must do instead
        # of wrapping into a small negative offset.
        for pos in ("-10", "-11", "-12", "-4294967295", "-2147483648"):
            tdSql.query(f"select substr('abcdefghij', {pos})")
            tdSql.checkData(0, 0, "abcdefghij")

        # Reference behaviour inside the 32-bit range must not change.
        tdSql.query("select substr('abcdefghij', 3)")
        tdSql.checkData(0, 0, "cdefghij")
        tdSql.query("select substr('abcdefghij', -3)")
        tdSql.checkData(0, 0, "hij")

        # 2. substr() length beyond the string returns the rest of it. The int32
        #    `subLen + 1` used to overflow, so these returned "" or a truncated value.
        for sql in ("select substr('abcdefghij', 3, 4294967298)",
                    "select substring('abcdefghij' from 3 for 4294967298)",
                    "select substr('abcdefghij', 3, 2147483647)",
                    "select substr('abcdefghij', 3, 2147483648)"):
            tdSql.query(sql)
            tdSql.checkData(0, 0, "cdefghij")

        tdSql.query("select substr('abcdefghij', 3, 100)")
        tdSql.checkData(0, 0, "cdefghij")

        # 3. substring_index() count beyond the number of separators returns the
        #    whole string in both directions; 2^32 + 1 used to mean count 1 and
        #    2^32 - 1 used to mean count -1.
        for cnt in ("3", "4294967297", "4294967295", "-4294967295"):
            tdSql.query(f"select substring_index('www.taosdata.com', '.', {cnt})")
            tdSql.checkData(0, 0, "www.taosdata.com")

        # Reference behaviour inside the 32-bit range must not change.
        tdSql.query("select substring_index('www.taosdata.com', '.', 1)")
        tdSql.checkData(0, 0, "www")
        tdSql.query("select substring_index('www.taosdata.com', '.', -1)")
        tdSql.checkData(0, 0, "com")

        # 4. mask_partial() with a prefix/suffix longer than the input masks all of
        #    it; the wrapped value used to produce "*bcdefg***" instead.
        for args in ("4294967297, 3", "3, 4294967297", "20, 3"):
            tdSql.query(f"select mask_partial('abcdefghij', {args}, '*')")
            tdSql.checkData(0, 0, "**********")

        tdSql.query("select mask_partial('abcdefghij', 2, 3, '*')")
        tdSql.checkData(0, 0, "**cdefg***")

        # 5. NCHAR keeps the same semantics. A length of 2^29 used to overflow the
        #    32-bit `subLen * TSDB_NCHAR_SIZE` product and return an empty string.
        for sql in ("select substr(cast('abcdefghij' as nchar(10)), 3, 536870912)",
                    "select substr(cast('abcdefghij' as nchar(10)), 3, 536870911)",
                    "select substr(cast('abcdefghij' as nchar(10)), 3, 4294967298)",
                    "select substr(cast('abcdefghij' as nchar(10)), 3, 100)"):
            tdSql.query(sql)
            tdSql.checkData(0, 0, "cdefghij")

        tdSql.query("select substr(cast('abcdefghij' as nchar(10)), 4294967297)")
        tdSql.checkData(0, 0, "")

        # 6. The arguments also come from a column, so the clamping cannot depend on
        #    the value being a query constant.
        tdSql.execute(
            "create table t (ts timestamp, s varchar(64), pos bigint, len bigint, cnt bigint)"
        )
        tdSql.execute("insert into t values (now, 'abcdefghij', 4294967297, 4294967298, 4294967297)")
        tdSql.execute("insert into t values (now + 1s, 'abcdefghij', 3, 536870912, 3)")

        tdSql.query("select pos, substr(s, pos) from t order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, "")
        tdSql.checkData(1, 1, "cdefghij")

        tdSql.query("select len, substr(s, 3, len) from t order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, "cdefghij")
        tdSql.checkData(1, 1, "cdefghij")

        tdSql.query("select cnt, substring_index('www.taosdata.com', '.', cnt) from t order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, "www.taosdata.com")
        tdSql.checkData(1, 1, "www.taosdata.com")

        tdSql.query("select pos, mask_partial(s, pos, 3, '*') from t order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, "**********")
        tdSql.checkData(1, 1, "**********")

# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

import hashlib
from decimal import Decimal

from new_test_framework.utils import tdLog, tdSql


class TestBinaryHexLiterals:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdSql.execute("drop database if exists binary_hex_literals")
        tdSql.execute("create database binary_hex_literals keep 36500 vgroups 2")
        tdSql.execute("use binary_hex_literals")

    def teardown_class(cls):
        tdSql.execute("drop database if exists binary_hex_literals")

    def do_expressions(self):
        tdSql.query("select x'000100ff', x'', 0x1af")
        for col, value in enumerate((b"\x00\x01\x00\xff", b"", b"\x01\xaf")):
            tdSql.checkData(0, col, value)
            assert tdSql.checkDataType(0, col, "VARBINARY")

        tdSql.query("select b'1', 0B100000000, b'000000001', 0X0001, 0x0")
        for col, value in enumerate((b"\x01", b"\x01\x00", b"\x00\x01", b"\x00\x01", b"\x00")):
            tdSql.checkData(0, col, value)
            assert tdSql.checkDataType(0, col, "VARBINARY")

        tdSql.query("select +b'1', +B'1', +0b1, +0B1, +x'01', +X'01', +0x1, +0X1")
        tdSql.checkRows(1)
        for col in range(8):
            tdSql.checkData(0, col, 1)
            assert tdSql.checkDataType(0, col, "BIGINT UNSIGNED")

        tdSql.query(
            "select +b'', +x'', length(b''), length(x''), "
            "x'000100ff' = 0x000100ff, length(x'000100ff'), "
            "x'000000000000000001' + 0, x'ffffffffffffffff' + 0"
        )
        for col, value in enumerate((0, 0, 0, 0, True, 4, 1, (1 << 64) - 1)):
            tdSql.checkData(0, col, value)
        assert tdSql.checkDataType(0, 7, "BIGINT UNSIGNED")
        tdSql.query("select 0x1af + 0")
        tdSql.checkData(0, 0, 431)
        tdSql.query(
            "select cast(x'01af' as decimal(10,2)), cast(x'01af' as decimal(20,2)), "
            "cast(x'ffffffffffffffff' as decimal(20,0))"
        )
        for col, value in enumerate((Decimal("431.00"), Decimal("431.00"), Decimal("18446744073709551615"))):
            tdSql.checkData(0, col, value)
        tdSql.error("select x'010000000000000000' + 0", expectedErrno=0x0224)

        for literal in ("x'1'", "x'0g'", "b'2'", "0x", "0b", "0x1g", "0b102"):
            tdSql.error(f"select {literal} + 0", expectedErrno=0x2600)
        tdSql.error("select 1 limit 0x1", expectedErrno=0x2600)
        print("binary and hexadecimal expressions ......................... [ passed ]")

    def do_writes(self):
        tdSql.execute(
            "create table t (ts timestamp, v varbinary(8), b blob, n bigint, old varchar(8))"
        )
        tdSql.execute(
            "insert into t values "
            "(1700000000000, x'000100ff', x'000100ff', 0x1, '0x01') "
            "(1700000000001, x'', b'', 0, 'old') "
            "(1700000000002, null, null, null, null)"
        )
        tdSql.query("select v, b, n, old from t order by ts")
        tdSql.checkRows(3)
        for col, value in enumerate((b"\x00\x01\x00\xff", b"\x00\x01\x00\xff", 1, "0x01")):
            tdSql.checkData(0, col, value)
        for col, value in enumerate((b"", b"", 0, "old")):
            tdSql.checkData(1, col, value)
        for col in range(4):
            tdSql.checkData(2, col, None)

        tdSql.query("select n + x'01' from t where n = 0x1")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 2)
        assert tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
        tdSql.execute(
            "create stable s (ts timestamp, v varbinary(8), n bigint) "
            "tags (tagv varbinary(8), tagi bigint)"
        )
        tdSql.execute(
            "insert into st1 using s tags(x'000100ff', x'01') "
            "values (1700000000000, x'000100ff', 1)"
        )
        tdSql.query("select tagv, tagi, v, n from s")
        tdSql.checkRows(1)
        for col, value in enumerate((b"\x00\x01\x00\xff", 1, b"\x00\x01\x00\xff", 1)):
            tdSql.checkData(0, col, value)
        tdSql.execute(
            "create stable text_literals (ts timestamp, s varchar(8), n nchar(8)) "
            "tags (tsval varchar(8), tnval nchar(8))"
        )
        tdSql.execute(
            "insert into text_literal_child using text_literals tags(x'410042', x'41e4b8ad') "
            "values (1700000000000, 0x410042, x'41e4b8ad')"
        )
        tdSql.query("select s, n, tsval, tnval from text_literal_child")
        for col, value in enumerate(("A\0B", "A中", "A\0B", "A中")):
            tdSql.checkData(0, col, value)
        tdSql.execute("alter table text_literal_child set tag tsval = 0x4142")
        tdSql.query("select tsval from text_literal_child")
        tdSql.checkData(0, 0, "AB")
        for column in ("s", "n"):
            tdSql.error(
                f"insert into text_literal_child (ts, {column}) values (1700000000001, x'ff')",
                expectedErrno=0x014B,
            )
        for tag in ("tsval", "tnval"):
            tdSql.error(f"alter table text_literal_child set tag {tag} = x'ff'", expectedErrno=0x014B)
        tdSql.error(
            "insert into t values(1700000000003, x'000102030405060708', x'', 1, 'x')",
            expectedErrno=0x2653,
        )
        print("binary and hexadecimal writes .............................. [ passed ]")

    def do_insert_select(self):
        tdSql.execute(
            "create table insert_select_target (ts timestamp, v varbinary(8), b blob, s varchar(8), "
            "n nchar(8), i bigint, u bigint unsigned, z bool, f double, d decimal(20,2))"
        )
        tdSql.execute(
            "insert into insert_select_target "
            "select ts, x'000100ff', x'000100ff', x'410042', x'41e4b8ad', "
            "x'01af', x'ffffffffffffffff', x'01', x'0100', x'01af' "
            "from t where ts=1700000000000"
        )
        tdSql.query("select v, b, s, n, i, u, z, f, d from insert_select_target")
        for col, value in enumerate(
            (b"\x00\x01\x00\xff", b"\x00\x01\x00\xff", "A\0B", "A中", 431, (1 << 64) - 1, True, 256.0, Decimal("431.00"))
        ):
            tdSql.checkData(0, col, value)
        tdSql.execute(
            "insert into insert_select_target (ts, v, b, s, n, i) "
            "select ts, x'', x'', x'', x'', x'' from t where ts=1700000000001"
        )
        tdSql.query("select v, b, s, n, i from insert_select_target where ts=1700000000001")
        for col, value in enumerate((b"", b"", "", "", 0)):
            tdSql.checkData(0, col, value)
        tdSql.error(
            "insert into insert_select_target (ts, v) select ts, x'000102030405060708' from t",
            expectedErrno=0x2653,
        )
        for column in ("s", "n"):
            tdSql.error(
                f"insert into insert_select_target (ts, {column}) select ts, x'ff' from t",
                expectedErrno=0x014B,
            )
        tdSql.error(
            "insert into insert_select_target (ts, i) select ts, x'010000000000000000' from t",
            expectedErrno=0x0224,
        )
        tdSql.execute("create table insert_select_multi (ts timestamp, n tinyint, b blob)")
        tdSql.execute("insert into insert_select_multi (b, ts, n) select b, ts, x'7f' from t")
        tdSql.query("select b, n from insert_select_multi order by ts")
        tdSql.checkRows(3)
        for row, blob in enumerate((b"\x00\x01\x00\xff", b"", None)):
            tdSql.checkData(row, 0, blob)
            tdSql.checkData(row, 1, 127)
        tdSql.execute(
            "insert into insert_select_multi (ts, n, b) "
            "select ts+20, x'02', b from t order by ts desc"
        )
        tdSql.query("select b, n from insert_select_multi where ts>=1700000000020 order by ts")
        tdSql.checkRows(3)
        for row, blob in enumerate((b"\x00\x01\x00\xff", b"", None)):
            tdSql.checkData(row, 0, blob)
            tdSql.checkData(row, 1, 2)
        tdSql.error("insert into insert_select_multi (ts, n) values (1, x'80')", expectedErrno=0x0216)
        tdSql.error("insert into insert_select_multi (ts, n) select ts, x'80' from t", expectedErrno=0x0216)
        tdSql.error(
            "insert into insert_select_target (ts, i) select ts, x'8000000000000000' from t",
            expectedErrno=0x0216,
        )
        tdSql.error(
            "insert into insert_select_target (ts, n) select ts, x'414243444546474849' from t",
            expectedErrno=0x2653,
        )
        large_bytes = "ab" * 65518
        tdSql.execute(
            f"insert into insert_select_multi (ts, b) select ts+10, x'{large_bytes}' "
            "from t where ts=1700000000000"
        )
        tdSql.query("select length(b) from insert_select_multi where ts=1700000000010")
        tdSql.checkData(0, 0, 65518)
        leading_zeros = "00" * 65518
        tdSql.execute(
            f"insert into insert_select_multi (ts, n) select ts+11, x'{leading_zeros}01' "
            "from t where ts=1700000000000"
        )
        tdSql.query("select n from insert_select_multi where ts=1700000000011")
        tdSql.checkData(0, 0, 1)
        tdSql.execute("create table insert_select_medium (ts timestamp, m mediumblob)")
        tdSql.execute("insert into insert_select_medium select ts, x'0000ff' from t")
        tdSql.query("select length(m) from insert_select_medium order by ts")
        tdSql.checkRows(3)
        for row in range(3):
            tdSql.checkData(row, 0, 3)
        tdSql.execute("create stable insert_select_st (ts timestamp, b blob) tags (label varchar(8))")
        tdSql.execute(
            "insert into insert_select_st (tbname, ts, b, label) "
            "select 'insert_select_child', ts, x'00ff', 'tag' from t where ts=1700000000000"
        )
        tdSql.query("select b, label from insert_select_child")
        tdSql.checkData(0, 0, b"\x00\xff")
        tdSql.checkData(0, 1, "tag")
        tdSql.error(
            "insert into insert_select_multi (ts, n) select ts, n from "
            "(select ts, x'01' as n from t)",
            expectedErrno=0x0100,
        )
        print("binary and hexadecimal insert select ....................... [ passed ]")

    def do_casts(self):
        tdSql.query(
            "select cast(x'410042' as varchar(3)), cast(x'410042' as nchar(3)), "
            "cast(x'00ff' as varbinary(2)), cast(x'00ff' as blob) "
            "from t where ts=1700000000000"
        )
        for col, value in enumerate(("A\0B", "A\0B", b"\x00\xff", b"\x00\xff")):
            tdSql.checkData(0, col, value)
        tdSql.query(
            "select cast(x'' as varchar(1)), cast(x'' as nchar(1)), "
            "cast(x'' as varbinary(1)), cast(x'' as blob)"
        )
        for col, value in enumerate(("", "", b"", b"")):
            tdSql.checkData(0, col, value)
        tdSql.query(
            "select cast(x'41e4b8ad' as varchar(3)), cast(x'41e4b8ad' as nchar(1)), "
            "concat(cast(x'64' as varchar(1)), cast(x'31' as varchar(1))), "
            "cast(x'0d' as varbinary(1)) & cast(x'0b' as varbinary(1)), "
            "cast(x'00ff' as blob) & cast(x'000f' as blob), "
            "concat(cast(x'410042' as varchar(3)), cast(x'43' as varchar(1)))"
        )
        for col, value in enumerate(("A", "A", "d1", b"\x09", b"\x00\x0f", "A\0BC")):
            tdSql.checkData(0, col, value)
        tdSql.error("select cast(x'0102' as varbinary(1))", expectedErrno=0x2653)
        for target, code in (("varchar(1)", 0x014B), ("nchar(1)", 0x3251)):
            tdSql.error(f"select cast(x'41ff' as {target})", expectedErrno=code)
        tdSql.error("select cast(v as varchar(8)) from t", expectedErrno=0x2802)
        print("binary and hexadecimal casts ............................... [ passed ]")

    def do_comparisons(self):
        tdSql.execute(
            "create table cmp (ts timestamp, v varbinary(8), b blob, s varchar(8), n nchar(8))"
        )
        tdSql.execute(
            "insert into cmp values "
            "(1700000000000, x'4100', x'4100', 'A', 'A') "
            "(1700000000001, x'', x'', '', '') "
            "(1700000000002, null, null, null, null)"
        )
        tdSql.query(
            "select v=x'4100', s=x'41', n=x'41000000', "
            "n=x'41' from cmp order by ts"
        )
        for row, values in enumerate(
            ((True, True, True, False), (False,) * 4, (None,) * 4)
        ):
            for col, value in enumerate(values):
                tdSql.checkData(row, col, value)
        tdSql.query(
            "select v=cast(x'4100' as varbinary(2)), "
            "v=unhex(x'34313030'), v=unhex(hex(x'4100')), v=unhex(x'475a'), "
            "v=(cast(x'4000' as varbinary(2)) | cast(x'0100' as varbinary(2))), "
            "n=cast(x'41000000' as varbinary(4)), "
            "n=cast(x'41' as varbinary(1)), n=cast(x'41' as varchar(2)), "
            "case n when cast(x'41000000' as varbinary(4)) then 1 else 0 end "
            "from cmp where ts=1700000000000"
        )
        for col, value in enumerate((True, True, True, None, True, True, False, True, 1)):
            tdSql.checkData(0, col, value)
        tdSql.query(
            "select n in ('A',x'42'), n in (x'42','A'), n not in ('A',x'42'), "
            "n in ('A',x'42',null), n in ('B',x'42',null), "
            "cast(x'41' as varbinary(1)) in ('A',x'42') "
            "from cmp where ts=1700000000000"
        )
        for col, value in enumerate((True, True, False, True, None, True)):
            tdSql.checkData(0, col, value)
        tdSql.query("select count(*) from cmp where n in ('A',x'42')")
        tdSql.checkData(0, 0, 1)
        tdSql.query("select n in ('A中', x'42') from text_literal_child")
        tdSql.checkData(0, 0, True)
        tdSql.query("select count(*) from cmp where v=x'4100'")
        tdSql.checkData(0, 0, 1)
        tdSql.query("select count(*) from cmp where x'4100'=v")
        tdSql.checkData(0, 0, 1)
        for expression, expected in (
            ("v=x'4100'", "X'4100'"),
            ("v=x'0041'", "X'0041'"),
            ("v=x'ff00'", "X'ff00'"),
            ("v=x''", "X''"),
            ("v=cast(x'4100' as varbinary(8))", "X'4100'"),
            ("s=cast(x'410042' as varchar(8))", "CAST(X'410042' AS VARCHAR(8))"),
            ("n=cast(x'410042' as nchar(8))", "CAST(X'410042' AS NCHAR(8))"),
            ("n=cast(x'41e4b8ad' as nchar(8))", "CAST(X'41e4b8ad' AS NCHAR(8))"),
        ):
            tdSql.query(f"explain verbose true select v from cmp where {expression}")
            plan = "\n".join(row[0] for row in tdSql.queryResult)
            assert expected in plan, plan
        tdSql.execute("create table cmp_long (ts timestamp, v varbinary(10000))")
        tdSql.query(f"explain verbose true select v from cmp_long where v=x'{'ab' * 9000}'")
        plan = "\n".join(row[0] for row in tdSql.queryResult)
        assert "[binary literal truncated]" in plan, plan
        tdSql.query(
            "select v in (x'4100', null), v not in (x'4100', null), "
            "s in (x'41'), n in (x'41000000') "
            "from cmp order by ts"
        )
        for row, values in enumerate(
            ((True, False, True, True), (None, None, False, False), (None,) * 4)
        ):
            for col, value in enumerate(values):
                tdSql.checkData(row, col, value)
        tdSql.query(
            "select case when v=x'4100' then x'ff' else x'' end from cmp order by ts"
        )
        for row, value in enumerate((b"\xff", b"", b"")):
            tdSql.checkData(row, 0, value)
        tdSql.execute("create table cmp_medium (ts timestamp, m mediumblob)")
        tdSql.execute(
            "insert into cmp_medium values "
            "(1700000000000, x'4100') (1700000000001, x'') (1700000000002, null)"
        )
        for column, table in (("b", "cmp"), ("m", "cmp_medium")):
            for expression in (
                f"{column}=x'4100'",
                f"x'4100'={column}",
                f"{column}>x''",
                f"{column} in (x'4100', null)",
                f"{column} not in (x'4100')",
                f"{column}=cast(x'4100' as varbinary(2))",
                f"{column}=unhex(hex(x'4100'))",
                f"{column}=unhex(x'475a')",
                f"case {column} when x'4100' then 1 else 0 end",
                f"case x'4100' when {column} then 1 else 0 end",
                f"case {column} when cast(x'4100' as varbinary(2)) then 1 else 0 end",
            ):
                tdSql.error(f"select {expression} from {table}", expectedErrno=0x6307)
            tdSql.error(f"select count(*) from {table} where {column}=x'4100'", expectedErrno=0x6307)
        tdSql.error("select b=cast(x'4100' as blob) from cmp", expectedErrno=0x6307)
        tdSql.error("select v=cast(x'4100' as blob) from cmp", expectedErrno=0x6307)
        tdSql.error("select cast(x'4100' as blob)=x'4100'", expectedErrno=0x6307)
        tdSql.query(
            "select x'41000000'=cast('A' as nchar(1)), x'41'=cast('A' as nchar(1)), "
            "x'2d4e0000'=cast('中' as nchar(1)), x'ff'>'A', x'' in (null), x'01'=null, "
            "x'' is null, x'00' is not null"
        )
        for col, value in enumerate((True, False, True, True, None, None, False, True)):
            tdSql.checkData(0, col, value)
        tdSql.error("select b='A' from cmp", expectedErrno=0x6307)
        tdSql.error("select b=v from cmp", expectedErrno=0x6307)
        tdSql.error("select b=unhex('4100') from cmp", expectedErrno=0x6307)
        tdSql.error("select ts from cmp where b is null", expectedErrno=0x6307)
        tdSql.error("select ts from cmp where b like 'A%'", expectedErrno=0x6307)
        print("binary and hexadecimal comparisons ......................... [ passed ]")

    def do_functions(self):
        payload = b"A\0B"
        tdSql.query(
            "select unhex(x'30304646'), hex(x'0001ff'), unhex(x''), unhex(x'475a'), "
            "hex(unhex(x'30304646')), length(unhex(x'30304646')), md5(x'410042'), "
            "sha2(x'410042', 256), sha2(x'410042', x'0100')"
        )
        expected = (
            b"\x00\xff", "0001FF", b"", None, "00FF", 2,
            hashlib.md5(payload).hexdigest(), hashlib.sha256(payload).hexdigest(), hashlib.sha256(payload).hexdigest(),
        )
        for col, value in enumerate(expected):
            tdSql.checkData(0, col, value)
        assert tdSql.checkDataType(0, 0, "VARBINARY")
        assert tdSql.checkDataType(0, 1, "VARCHAR")
        tdSql.error("select concat(x'64', x'31')", expectedErrno=0x0100)

        tdSql.execute(
            "create table fn (ts timestamp, v varbinary(8), bits int, k varchar(16), iv varchar(16))"
        )
        tdSql.execute(
            "insert into fn values "
            "(1700000000000, x'410042', 256, 'key1', '0123456789abcdef') "
            "(1700000000001, x'410042', 512, 'key2', 'fedcba9876543210') "
            "(1700000000002, null, null, null, null)"
        )
        tdSql.query("select sha2(x'410042', bits), sha2(v, bits), sha2(v, x'0100') from fn order by ts")
        for row, value in enumerate((hashlib.sha256(payload).hexdigest(), hashlib.sha512(payload).hexdigest(), None)):
            tdSql.checkData(row, 0, value)
            tdSql.checkData(row, 1, value)
            tdSql.checkData(row, 2, hashlib.sha256(payload).hexdigest() if value is not None else None)

        tdSql.query(
            "select hex(aes_encrypt(x'410042', 'key1', '0123456789abcdef')), "
            "hex(aes_encrypt(x'410042', 'key2', 'fedcba9876543210'))"
        )
        cipher = (tdSql.getData(0, 0), tdSql.getData(0, 1))
        assert cipher[0] != cipher[1]
        tdSql.query(
            "select hex(aes_encrypt(x'410042', k, iv)), hex(aes_encrypt(v, k, iv)), "
            "hex(aes_decrypt(aes_encrypt(x'410042', k, iv), k, iv)) from fn order by ts"
        )
        for row in range(3):
            expected_cipher = cipher[row] if row < 2 else None
            tdSql.checkData(row, 0, expected_cipher)
            tdSql.checkData(row, 1, expected_cipher)
            tdSql.checkData(row, 2, "410042" if row < 2 else None)

        if tdSql.query("select hex(sm4_encrypt('a', 'key'))", queryTimes=1, exit=False) is not False:
            tdSql.query(
                "select hex(sm4_encrypt(x'410042', k)), hex(sm4_encrypt(v, k)), "
                "hex(sm4_decrypt(sm4_encrypt(x'410042', k), k)) from fn order by ts"
            )
            for row in range(3):
                tdSql.checkData(row, 1, tdSql.getData(row, 0))
                tdSql.checkData(row, 2, "410042" if row < 2 else None)
            assert tdSql.getData(0, 0) != tdSql.getData(1, 0)
        print("binary and hexadecimal functions ........................... [ passed ]")

    def do_boundaries(self):
        tdSql.query("show local variables like 'maxSQLLength'")
        tdSql.checkRows(1)
        old_max_sql = int(tdSql.getData(0, 1))
        try:
            tdSql.execute("alter local 'maxSQLLength' '1048576'")
            tdSql.execute("create table maxv (ts timestamp, v varbinary(65517))")
            tdSql.error(
                "create table overmaxv (ts timestamp, v varbinary(65518))",
                expectedErrno=0x2642,
            )
            tdSql.execute(f"insert into maxv values(1700000000000, x'{'ff' * 65517}')")
            tdSql.query("select v from maxv")
            tdSql.checkRows(1)
            matches = tdSql.getData(0, 0) == b"\xff" * 65517
            assert matches, "maximum VARBINARY payload mismatch"
            tdSql.query(f"select v=x'{'ff' * 65517}' from maxv")
            tdSql.checkData(0, 0, True)
            tdSql.query(f"select count(*) from maxv where v in (x'{'ff' * 65517}')")
            tdSql.checkData(0, 0, 1)
            tdSql.error(f"insert into maxv values(1700000000001, x'{'ff' * 65518}')")
            assert tdSql.errno & 0xFFFF == 0x2653

            tdSql.query(f"select x'{'00' * 65517}01' + 0")
            tdSql.checkData(0, 0, 1)
            assert tdSql.checkDataType(0, 0, "BIGINT UNSIGNED")
            tdSql.query(f"select cast(x'{'ff' * 65517}' as varbinary(65517))")
            assert tdSql.getData(0, 0) == b"\xff" * 65517
            tdSql.query(f"select hex(x'{'ff' * 32758}'), hex(x'{'ff' * 32759}')")
            tdSql.checkData(0, 0, "FF" * 32758)
            tdSql.checkData(0, 1, None)
            tdSql.error(
                f"select cast(x'{'ff' * 65518}' as varbinary(65517))",
                expectedErrno=0x2653,
            )
            tdSql.query(f"select cast(x'{'ab' * 65518}' as blob)")
            assert tdSql.getData(0, 0) == b"\xab" * 65518

            tdSql.execute("create table bigblob (ts timestamp, v blob)")
            prefix = "insert into bigblob values(1700001000000, x'"
            suffix = "')"
            if (1048576 - len(prefix) - len(suffix)) % 2:
                prefix = "insert into bigblob values(1700001000000,  x'"
            sql = prefix + "ab" * ((1048576 - len(prefix) - len(suffix)) // 2) + suffix
            assert len(sql) == 1048576
            tdSql.execute(sql)
            tdSql.error(sql + " ")
            assert tdSql.errno & 0xFFFF == 0x0219

            tdSql.execute("alter local 'maxSQLLength' '41943040'")
            size = (16 << 20) - 4
            payload = (bytes(range(256)) * (size // 256 + 1))[:size]
            tdSql.execute(f"insert into bigblob values(1700001000001, x'{payload.hex()}')")
            tdSql.query("select v from bigblob where ts=1700001000001")
            tdSql.checkRows(1)
            matches = tdSql.getData(0, 0) == payload
            assert matches, "maximum BLOB payload mismatch"
            tdSql.execute(
                f"insert into bigblob select ts+100, x'{payload.hex()}' "
                "from t where ts=1700000000000"
            )
            tdSql.query("select v from bigblob where ts=1700000000100")
            tdSql.checkRows(1)
            assert tdSql.getData(0, 0) == payload, "maximum INSERT SELECT BLOB payload mismatch"
            tdSql.error(f"insert into bigblob values(1700001000002, x'{(payload + b'x').hex()}')")
            assert tdSql.errno & 0xFFFF == 0x6303
            assert tdSql.error_info == "Blob value too long"
            tdSql.error(f"insert into bigblob select ts+100, x'{(payload + b'x').hex()}' from t")
            assert tdSql.errno & 0xFFFF == 0x6303
            assert tdSql.error_info == "Blob value too long"
            tdSql.query(f"select cast(x'{payload.hex()}' as blob)")
            assert tdSql.getData(0, 0) == payload, "maximum BLOB cast mismatch"
            tdSql.error(f"select cast(x'{(payload + b'x').hex()}' as blob)", expectedErrno=0x6303)
        finally:
            tdSql.execute(f"alter local 'maxSQLLength' '{old_max_sql}'")
        print("binary and hexadecimal boundaries ........................... [ passed ]")

    def do_virtual_table(self):
        tdSql.execute("create table virtual_source (ts timestamp, n int, v varbinary(8))")
        tdSql.execute(
            "insert into virtual_source values "
            "(1700000000000, 1, x'4100') (1700000000001, 2, x'') (1700000000002, null, null)"
        )
        tdSql.execute(
            "create vtable literal_virtual (ts timestamp, n int from virtual_source.n, "
            "v varbinary(8) from virtual_source.v)"
        )
        tdSql.query("select n + x'01', v = x'4100', length(x'') from literal_virtual order by ts")
        tdSql.checkRows(3)
        for row, values in enumerate(((2, True, 0), (3, False, 0), (None, None, 0))):
            for col, value in enumerate(values):
                tdSql.checkData(row, col, value)
        for predicate, expected in (
            ("n = x'01' and ts >= 1700000000000", 1),
            ("n = length(x'0102') and ts >= 1700000000000", 1),
            ("n = x'01' or n = 2", 2),
            ("ts >= x'018bcfe56801'", 2),
            ("v = x''", 1),
        ):
            tdSql.query(f"select count(*) from literal_virtual where {predicate}")
            tdSql.checkData(0, 0, expected)
        print("binary literals on virtual tables .......................... [ passed ]")

    def test_binary_hex_literals(self):
        """Binary and hexadecimal literal end-to-end coverage

        Verify supported expressions, writes, tags, and length limits.

        Catalog:
            - DataTypes

        Since: v3.5.0.0

        Labels: common

        Jira: None
        """
        self.do_expressions()
        self.do_writes()
        self.do_insert_select()
        self.do_casts()
        self.do_comparisons()
        self.do_functions()
        self.do_boundaries()

    def test_binary_hex_virtual_table(self):
        """Binary literals in virtual table queries

        Verify projections and local predicates, including timestamp ranges.

        Catalog:
            - DataTypes

        Since: v3.5.0.0

        Labels: common

        Jira: None
        """
        self.do_virtual_table()

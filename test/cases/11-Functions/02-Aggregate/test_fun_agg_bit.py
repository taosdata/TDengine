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

"""BIT_AND / BIT_OR / BIT_XOR (MySQL compatible bitwise aggregates) coverage."""

from new_test_framework.utils import tdLog, tdSql

MASK64 = (1 << 64) - 1
MAX_U64 = MASK64

TS = "2024-01-01 00:00:"
BASE_MS = 1704067200000  # 2024-01-01 00:00:00.000

DB = "test_bit_agg"
DB_MS = "test_bit_agg_ms"
DB_SS = "test_bit_agg_ss"


def u64(value):
    return value & MASK64


def bit_or(values):
    acc = 0
    for value in values:
        if value is not None:
            acc = (acc | u64(value)) & MASK64
    return acc


def bit_and(values):
    acc = MAX_U64
    for value in values:
        if value is not None:
            acc &= u64(value)
    return acc


def bit_xor(values):
    acc = 0
    for value in values:
        if value is not None:
            acc = (acc ^ u64(value)) & MASK64
    return acc


def bytes_apply(values, op):
    acc = None
    for value in values:
        if value is None:
            continue
        if acc is None:
            acc = bytearray(value)
            continue
        for i in range(len(acc)):
            acc[i] = op(acc[i], value[i])
    return None if acc is None else bytes(acc)


def bytes_or(values):
    return bytes_apply(values, lambda a, b: a | b)


def bytes_and(values):
    return bytes_apply(values, lambda a, b: a & b)


def bytes_xor(values):
    return bytes_apply(values, lambda a, b: a ^ b)


def hex_literal(data):
    return "\\x" + data.hex().upper()


class TestFunAggBit:
    """BIT_AND/BIT_OR/BIT_XOR semantic, type, multi-stage and window coverage."""

    def setup_class(cls):
        cls.replicaVar = 1
        tdLog.debug(f"start to execute {__file__}")

    # ---------------------------------------------------------------- helpers
    def _use_db(self, name=DB):
        tdSql.execute(f"drop database if exists {name}")
        tdSql.execute(f"create database {name} precision 'ms'")
        tdSql.execute(f"use {name}")

    def _check3(self, sql, exp_or, exp_and, exp_xor, rows=1):
        tdSql.query(sql)
        tdSql.checkRows(rows)
        tdSql.checkData(0, 0, exp_or)
        tdSql.checkData(0, 1, exp_and)
        tdSql.checkData(0, 2, exp_xor)

    def _insert(self, table, rows):
        values = " ".join(f"('{ts}',{value})" for ts, value in rows)
        tdSql.execute(f"insert into {table} values {values}")

    # ------------------------------------------------------- 6.1 numeric basics
    def do_numeric_basic(self):
        self._use_db()

        tdSql.execute("create table t_bit (ts timestamp, v int)")
        self._insert(
            "t_bit",
            [
                (f"{TS}01.000", 5),
                (f"{TS}02.000", 3),
                (f"{TS}03.000", "NULL"),
                (f"{TS}04.000", 12),
                (f"{TS}05.000", 6),
            ],
        )
        # 0101 | 0011 | 1100 | 0110 = 1111; & = 0000; ^ = 1100
        self._check3("select bit_or(v), bit_and(v), bit_xor(v) from t_bit", 15, 0, 12)

        tdSql.query("select count(*), count(v), bit_or(v) from t_bit")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 5)
        tdSql.checkData(0, 1, 4)
        tdSql.checkData(0, 2, 15)

        # NULL at first / middle / last / consecutive positions must not reset the accumulator.
        for name, rows, exp in (
            ("t_null_first", [("NULL"), 5, 3], (7, 1, 6)),
            ("t_null_mid", [5, ("NULL"), 3], (7, 1, 6)),
            ("t_null_last", [5, 3, ("NULL")], (7, 1, 6)),
            ("t_null_multi", [("NULL"), 5, ("NULL"), 3, ("NULL")], (7, 1, 6)),
        ):
            tdSql.execute(f"create table {name} (ts timestamp, v int)")
            self._insert(
                name,
                [(f"{TS}{i + 1:02d}.000", v) for i, v in enumerate(rows)],
            )
            self._check3(
                f"select bit_or(v), bit_and(v), bit_xor(v) from {name}",
                exp[0],
                exp[1],
                exp[2],
            )

        # single row returns that value
        tdSql.execute("create table t_single (ts timestamp, v int)")
        self._insert("t_single", [(f"{TS}01.000", 7)])
        self._check3("select bit_or(v), bit_and(v), bit_xor(v) from t_single", 7, 7, 7)

        # duplicates: only BIT_XOR cancels on an even count
        tdSql.execute("create table t_dup2 (ts timestamp, v int)")
        self._insert("t_dup2", [(f"{TS}01.000", 5), (f"{TS}02.000", 5)])
        self._check3("select bit_or(v), bit_and(v), bit_xor(v) from t_dup2", 5, 5, 0)

        tdSql.execute("create table t_dup3 (ts timestamp, v int)")
        self._insert(
            "t_dup3", [(f"{TS}01.000", 5), (f"{TS}02.000", 5), (f"{TS}03.000", 5)]
        )
        self._check3("select bit_or(v), bit_and(v), bit_xor(v) from t_dup3", 5, 5, 5)

        # all NULL rows still produce one row with the neutral values
        tdSql.execute("create table t_all_null (ts timestamp, v int)")
        self._insert("t_all_null", [(f"{TS}01.000", "NULL"), (f"{TS}02.000", "NULL")])
        self._check3(
            "select bit_or(v), bit_and(v), bit_xor(v) from t_all_null", 0, MAX_U64, 0
        )

        # empty table: one row with the neutral values (countAlwaysReturnValue = 1)
        tdSql.execute("create table t_empty (ts timestamp, v int)")
        self._check3("select bit_or(v), bit_and(v), bit_xor(v) from t_empty", 0, MAX_U64, 0)
        tdSql.query("select count(*), bit_or(v), bit_and(v), bit_xor(v) from t_empty")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(0, 1, 0)
        tdSql.checkData(0, 2, MAX_U64)
        tdSql.checkData(0, 3, 0)

        # WHERE filter removing every row behaves like an empty input
        self._check3(
            "select bit_or(v), bit_and(v), bit_xor(v) from t_bit "
            "where ts < '1970-01-02 00:00:00'",
            0,
            MAX_U64,
            0,
        )
        self._check3(
            "select bit_or(v), bit_and(v), bit_xor(v) from t_bit "
            f"where ts >= '{TS}02.000'",
            15,
            0,
            9,
        )

        # countAlwaysReturnValue = 0 removes the empty-input result row, exactly like COUNT
        try:
            tdSql.execute("alter all dnodes 'countAlwaysReturnValue' '0'")
            tdSql.query("select bit_or(v), bit_and(v), bit_xor(v) from t_empty")
            tdSql.checkRows(0)
            tdSql.query("select count(*) from t_empty")
            tdSql.checkRows(0)
            # rows exist but all values are NULL: a result row is still produced
            self._check3(
                "select bit_or(v), bit_and(v), bit_xor(v) from t_all_null", 0, MAX_U64, 0
            )
        finally:
            tdSql.execute("alter all dnodes 'countAlwaysReturnValue' '1'")

        tdSql.query("select bit_or(v) from t_empty")
        tdSql.checkRows(1)

    # --------------------------------------------------- 6.2 binary evaluation
    def do_binary_basic(self):
        self._use_db()

        tdSql.execute("create table t_bin (ts timestamp, m varbinary(2))")
        tdSql.execute(
            "insert into t_bin values "
            f"('{TS}01.000','{hex_literal(b'\x0a\x0b')}')"
            f"('{TS}02.000','{hex_literal(b'\x0c\x0d')}')"
            f"('{TS}03.000',NULL)"
            f"('{TS}04.000','{hex_literal(b'\x0a\x0b')}')"
        )
        self._check3(
            "select bit_or(m), bit_and(m), bit_xor(m) from t_bin",
            b"\x0e\x0f",
            b"\x08\x09",
            b"\x0c\x0d",
        )

        tdSql.query("select count(*), count(m), bit_or(m) from t_bin")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 4)
        tdSql.checkData(0, 1, 3)
        tdSql.checkData(0, 2, b"\x0e\x0f")

        # result keeps the input type and byte length
        tdSql.query("select bit_or(m) from t_bin")
        assert tdSql.checkDataType(0, 0, "VARBINARY")
        tdSql.query("select length(bit_or(m)) from t_bin")
        tdSql.checkData(0, 0, 2)

        # NULL at first position lets the first non-NULL value define the length
        tdSql.execute("create table t_bin_null_first (ts timestamp, m varbinary(2))")
        tdSql.execute(
            "insert into t_bin_null_first values "
            f"('{TS}01.000',NULL)"
            f"('{TS}02.000','{hex_literal(b'\x0a\x0b')}')"
            f"('{TS}03.000','{hex_literal(b'\x0c\x0d')}')"
        )
        self._check3(
            "select bit_or(m), bit_and(m), bit_xor(m) from t_bin_null_first",
            b"\x0e\x0f",
            b"\x08\x09",
            b"\x06\x06",
        )

        # single row
        tdSql.execute("create table t_bin_single (ts timestamp, m varbinary(2))")
        tdSql.execute(
            f"insert into t_bin_single values ('{TS}01.000','{hex_literal(b'\x0a\x0b')}')"
        )
        self._check3(
            "select bit_or(m), bit_and(m), bit_xor(m) from t_bin_single",
            b"\x0a\x0b",
            b"\x0a\x0b",
            b"\x0a\x0b",
        )

        # duplicates: XOR cancels byte by byte
        tdSql.execute("create table t_bin_dup (ts timestamp, m varbinary(2))")
        tdSql.execute(
            "insert into t_bin_dup values "
            f"('{TS}01.000','{hex_literal(b'\x0a\x0b')}')"
            f"('{TS}02.000','{hex_literal(b'\x0a\x0b')}')"
        )
        self._check3(
            "select bit_or(m), bit_and(m), bit_xor(m) from t_bin_dup",
            b"\x0a\x0b",
            b"\x0a\x0b",
            b"\x00\x00",
        )

        # XOR cancellation happens per byte position
        tdSql.execute("create table t_bin_xor (ts timestamp, m varbinary(2))")
        tdSql.execute(
            "insert into t_bin_xor values "
            f"('{TS}01.000','{hex_literal(b'\x0a\x0b')}')"
            f"('{TS}02.000','{hex_literal(b'\x0a\x0b')}')"
            f"('{TS}03.000','{hex_literal(b'\x0c\x0d')}')"
            f"('{TS}04.000','{hex_literal(b'\x0c\x0d')}')"
        )
        self._check3(
            "select bit_or(m), bit_and(m), bit_xor(m) from t_bin_xor",
            b"\x0e\x0f",
            b"\x08\x09",
            b"\x00\x00",
        )

        # character columns must be CAST to VARBINARY before byte-wise evaluation
        tdSql.execute("create table t_vchar (ts timestamp, c varchar(4))")
        tdSql.execute(
            f"insert into t_vchar values ('{TS}01.000','AB')('{TS}02.000','CD')"
        )
        self._check3(
            "select bit_or(cast(c as varbinary(4))), "
            "bit_and(cast(c as varbinary(4))), "
            "bit_xor(cast(c as varbinary(4))) from t_vchar",
            b"CF",
            b"A@",
            b"\x02\x06",
        )

        # constant binary arguments
        tdSql.query("select bit_and(cast('AB' as varbinary(2)))")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, b"AB")
        tdSql.query(
            "select bit_or(cast('AB' as varbinary(2))), "
            "bit_xor(cast('AB' as varbinary(2)))"
        )
        tdSql.checkData(0, 0, b"AB")
        tdSql.checkData(0, 1, b"AB")

        # BLOB / MEDIUMBLOB are accepted and keep their type
        tdSql.execute("create table t_blob (ts timestamp, m blob)")
        tdSql.execute(
            "insert into t_blob values "
            f"('{TS}01.000','{hex_literal(b'\x0a\x0b')}')"
            f"('{TS}02.000','{hex_literal(b'\x0c\x0d')}')"
        )
        self._check3(
            "select bit_or(m), bit_and(m), bit_xor(m) from t_blob",
            b"\x0e\x0f",
            b"\x08\x09",
            b"\x06\x06",
        )

        tdSql.execute("create table t_mblob (ts timestamp, m mediumblob)")
        tdSql.execute(
            "insert into t_mblob values "
            f"('{TS}01.000','{hex_literal(b'\x0a\x0b')}')"
            f"('{TS}02.000','{hex_literal(b'\x0c\x0d')}')"
        )
        # the client cannot decode a MEDIUMBLOB column, so read the bytes back as VARBINARY
        tdSql.query(
            "select length(bit_or(m)), length(bit_and(m)), length(bit_xor(m)) from t_mblob"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 2)
        tdSql.checkData(0, 1, 2)
        tdSql.checkData(0, 2, 2)
        tdSql.query(
            "select cast(bit_or(m) as varbinary(2)), "
            "cast(bit_and(m) as varbinary(2)), "
            "cast(bit_xor(m) as varbinary(2)) from t_mblob"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, b"\x0e\x0f")
        tdSql.checkData(0, 1, b"\x08\x09")
        tdSql.checkData(0, 2, b"\x06\x06")

    # -------------------------------------- 6.2 binary equal-length and empties
    def do_binary_length_and_null(self):
        self._use_db()

        tdSql.execute("create table t_bin_bad (ts timestamp, m varbinary(4))")
        tdSql.execute(
            "insert into t_bin_bad values "
            f"('{TS}01.000','{hex_literal(b'\x0a\x0b\x0c\x0d')}')"
            f"('{TS}02.000','{hex_literal(b'\x0a')}')"
        )
        tdSql.error(
            "select bit_or(m) from t_bin_bad", expectedErrno=0x2803
        )
        tdSql.error(
            "select bit_and(m) from t_bin_bad", expectedErrno=0x2803
        )
        tdSql.error(
            "select bit_xor(m) from t_bin_bad", expectedErrno=0x2803
        )

        # padding the short value to the same length makes the query succeed
        tdSql.execute("create table t_bin_fixed (ts timestamp, m varbinary(4))")
        tdSql.execute(
            "insert into t_bin_fixed values "
            f"('{TS}01.000','{hex_literal(b'\x0a\x0b\x0c\x0d')}')"
            f"('{TS}02.000','{hex_literal(b'\x0a\x00\x00\x00')}')"
        )
        self._check3(
            "select bit_or(m), bit_and(m), bit_xor(m) from t_bin_fixed",
            b"\x0a\x0b\x0c\x0d",
            b"\x0a\x00\x00\x00",
            b"\x00\x0b\x0c\x0d",
        )

        # the equal-length rule is enforced per group: different groups may differ in length
        tdSql.execute("create table st_bin_g (ts timestamp, m varbinary(4)) tags (g int)")
        tdSql.execute("create table g2 using st_bin_g tags (2)")
        tdSql.execute("create table g4 using st_bin_g tags (4)")
        tdSql.execute(
            "insert into g2 values "
            f"('{TS}01.000','{hex_literal(b'\x0a\x0b')}')"
            f"('{TS}02.000','{hex_literal(b'\x0c\x0d')}')"
        )
        tdSql.execute(
            "insert into g4 values "
            f"('{TS}01.000','{hex_literal(b'\x01\x02\x03\x04')}')"
            f"('{TS}02.000','{hex_literal(b'\x05\x06\x07\x08')}')"
        )
        tdSql.query(
            "select g, bit_or(m), bit_and(m), bit_xor(m) from st_bin_g group by g order by g"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, b"\x0e\x0f")
        tdSql.checkData(0, 2, b"\x08\x09")
        tdSql.checkData(0, 3, b"\x06\x06")
        tdSql.checkData(1, 1, b"\x05\x06\x07\x0c")
        tdSql.checkData(1, 2, b"\x01\x02\x03\x00")
        tdSql.checkData(1, 3, b"\x04\x04\x04\x0c")

        # empty / all NULL / fully filtered inputs return NULL, not a zero filled value
        tdSql.execute("create table t_bin_all_null (ts timestamp, m varbinary(2))")
        tdSql.execute(
            f"insert into t_bin_all_null values ('{TS}01.000',NULL)('{TS}02.000',NULL)"
        )
        for sql in (
            "select bit_or(m), bit_and(m), bit_xor(m) from t_bin_all_null",
            "select bit_or(m) from t_bin_bad where ts < '1970-01-02 00:00:00'",
        ):
            tdSql.query(sql)
            tdSql.checkRows(1)
            for col in range(tdSql.queryCols):
                tdSql.checkData(0, col, None)

        tdSql.execute("create table t_bin_empty (ts timestamp, m varbinary(2))")
        tdSql.query("select bit_or(m), bit_and(m), bit_xor(m) from t_bin_empty")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, None)

        try:
            tdSql.execute("alter all dnodes 'countAlwaysReturnValue' '0'")
            tdSql.query("select bit_or(m) from t_bin_empty")
            tdSql.checkRows(0)
        finally:
            tdSql.execute("alter all dnodes 'countAlwaysReturnValue' '1'")
        tdSql.query("select bit_or(m) from t_bin_empty")
        tdSql.checkRows(1)

    # ------------------------------------------------------- 6.3 types and values
    def do_types_and_values(self):
        self._use_db()

        tdSql.execute(
            "create table t_types (ts timestamp, ti tinyint, si smallint, i int, "
            "bi bigint, uti tinyint unsigned, usi smallint unsigned, "
            "ui int unsigned, ubi bigint unsigned, b bool)"
        )
        tdSql.execute(
            "insert into t_types values "
            f"('{TS}01.000',5,5,5,5,5,5,5,5,true)"
            f"('{TS}02.000',3,3,3,3,3,3,3,3,false)"
            f"('{TS}03.000',NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL)"
        )
        for column in ("ti", "si", "i", "bi", "uti", "usi", "ui", "ubi"):
            self._check3(
                f"select bit_or({column}), bit_and({column}), bit_xor({column}) from t_types",
                7,
                1,
                6,
            )
        # BOOL true/false aggregate as 1/0
        self._check3(
            "select bit_or(b), bit_and(b), bit_xor(b) from t_types", 1, 0, 1
        )

        # numeric results are always UBIGINT (8 bytes), independent of the input type
        for column in ("ti", "si", "i", "bi", "uti", "usi", "ui", "ubi", "b"):
            tdSql.query(f"select bit_or({column}) from t_types")
            assert tdSql.checkDataType(0, 0, "BIGINT UNSIGNED"), column

        # signed values are sign extended to the full 64 bit pattern
        tdSql.execute("create table t_neg (ts timestamp, ti tinyint, v int)")
        tdSql.execute(
            f"insert into t_neg values ('{TS}01.000',-2,-2)('{TS}02.000',NULL,NULL)"
        )
        self._check3(
            "select bit_and(ti), bit_or(ti), bit_xor(ti) from t_neg",
            MAX_U64 - 1,
            MAX_U64 - 1,
            MAX_U64 - 1,
        )
        self._check3(
            "select bit_and(v), bit_or(v), bit_xor(v) from t_neg",
            MAX_U64 - 1,
            MAX_U64 - 1,
            MAX_U64 - 1,
        )

        tdSql.execute("create table t_neg_mix (ts timestamp, v int)")
        tdSql.execute(f"insert into t_neg_mix values ('{TS}01.000',-1)('{TS}02.000',5)")
        self._check3(
            "select bit_and(v), bit_or(v), bit_xor(v) from t_neg_mix", 5, MAX_U64, MAX_U64 - 5
        )

        # UBIGINT upper bound participates without truncation
        tdSql.execute("create table t_umax (ts timestamp, v bigint unsigned)")
        tdSql.execute(
            "insert into t_umax values "
            f"('{TS}01.000',18446744073709551615)('{TS}02.000',5)"
        )
        self._check3(
            "select bit_and(v), bit_or(v), bit_xor(v) from t_umax", 5, MAX_U64, MAX_U64 - 5
        )

        # constant arguments, with and without a table source
        tdSql.query("select bit_and(1), bit_or(1), bit_xor(1)")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(0, 2, 1)

        tdSql.query("select bit_and(null), bit_or(null), bit_xor(null)")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, MAX_U64)
        tdSql.checkData(0, 1, 0)
        tdSql.checkData(0, 2, 0)

        self._check3(
            "select bit_or(null), bit_and(null), bit_xor(null) from t_types",
            0,
            MAX_U64,
            0,
        )

        # constant arguments with a table source: the executor has to materialize the constant as
        # an input column for every accepted input type (BOOL, integers other than BIGINT, binary)
        tdSql.query("select bit_or(true), bit_and(true), bit_xor(true) from t_types")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(0, 2, 1)

        tdSql.query(
            "select bit_or(cast(1 as tinyint)), bit_and(cast(3 as smallint)), "
            "bit_xor(cast(5 as int)) from t_types"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 3)
        tdSql.checkData(0, 2, 5)

        # constant binary arguments keep their bytes and their length
        tdSql.query(
            "select bit_or(cast('AB' as varbinary(2))), "
            "bit_and(cast('AB' as varbinary(2))), "
            "bit_xor(cast('AB' as varbinary(2))) from t_types"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, b"AB")
        tdSql.checkData(0, 1, b"AB")
        tdSql.checkData(0, 2, b"AB")

        tdSql.query("select bit_or(cast('AB' as blob)) from t_types")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, b"AB")

        # expression arguments whose result type stays integral
        tdSql.execute("create table t_expr (ts timestamp, v int)")
        self._insert("t_expr", [(f"{TS}01.000", 5), (f"{TS}02.000", 3), (f"{TS}03.000", 12)])
        self._check3(
            "select bit_or(cast(v as bigint)), bit_and(cast(v as bigint)), "
            "bit_xor(cast(v as bigint)) from t_expr",
            15,
            0,
            10,
        )
        self._check3(
            "select bit_or(abs(v)), bit_and(abs(v)), bit_xor(abs(v)) from t_expr", 15, 0, 10
        )
        self._check3(
            "select bit_or(case when v > 4 then 1 else 0 end), "
            "bit_and(case when v > 4 then 1 else 0 end), "
            "bit_xor(case when v > 4 then 1 else 0 end) from t_expr",
            1,
            0,
            0,
        )

        # aggregate result takes part in arithmetic through the regular promotion rules
        tdSql.query("select bit_or(v) + 1 from t_expr")
        tdSql.checkData(0, 0, 16)
        tdSql.query("select cast(bit_and(v) as bigint) from t_expr")
        tdSql.checkData(0, 0, 0)

    # ------------------------------------------------------ 6.4 multi stage
    def _make_stage_dataset(self, db, vgroups, batched):
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups {vgroups} precision 'ms'")
        tdSql.execute(f"use {db}")
        tdSql.execute(
            "create stable st (ts timestamp, v bigint, m varbinary(4)) tags (g int)"
        )
        rows = {}
        for i in range(6):
            tdSql.execute(f"create table ct{i} using st tags ({i % 2})")
            table_rows = []
            for k in range(4):
                value = (i * 37 + k * 11) % 97 - 30
                mask = bytes([(i * 17 + k * 3) & 0xFF, (i * 29 + k * 5) & 0xFF,
                              (i * 41 + k * 7) & 0xFF, (i * 53 + k * 11) & 0xFF])
                table_rows.append((BASE_MS + k * 1000 + i * 100, value, mask))
            rows[f"ct{i}"] = table_rows
        # a subtable with no usable value must not disturb the merge result
        tdSql.execute("create table ct_null using st tags (1)")

        def insert_rows(selection):
            for name, table_rows in rows.items():
                current = [r for r in table_rows if selection(r)]
                if not current:
                    continue
                values = " ".join(
                    f"({ts},{value},'{hex_literal(mask)}')"
                    for ts, value, mask in current
                )
                tdSql.execute(f"insert into {name} values {values}")

        if batched:
            insert_rows(lambda r: r[0] < BASE_MS + 2000)
            tdSql.execute(f"flush database {db}")
            insert_rows(lambda r: r[0] >= BASE_MS + 2000)
        else:
            insert_rows(lambda r: True)
        tdSql.execute(f"insert into ct_null values ({BASE_MS},NULL,NULL)")

        all_rows = [r for table_rows in rows.values() for r in table_rows]
        all_rows.append((BASE_MS, None, None))
        return all_rows

    def do_multistage(self):
        expected = self._make_stage_dataset(DB_MS, 2, True)
        # build the single vgroup twin with the very same data
        tdSql.execute(f"drop database if exists {DB_SS}")
        tdSql.execute(f"create database {DB_SS} vgroups 1 precision 'ms'")
        self._make_stage_dataset(DB_SS, 1, False)

        # the multi vgroup plan must contain a vnode pre-aggregation and a coordinator merge
        tdSql.execute(f"use {DB_MS}")
        tdSql.query("explain select bit_or(v), bit_and(v), bit_xor(v) from st")
        plan = " ".join(str(row[0]) for row in tdSql.queryResult)
        assert plan.count("Aggregate") >= 2, plan
        assert "Data Exchange" in plan, plan

        queries = [
            "select bit_or(v), bit_and(v), bit_xor(v) from st",
            "select bit_or(m), bit_and(m), bit_xor(m) from st",
            "select g, bit_or(v), bit_and(v), bit_xor(v) from st group by g order by g",
            "select g, bit_or(m), bit_and(m), bit_xor(m) from st group by g order by g",
            "select _wstart, bit_or(v), bit_and(v), bit_xor(v) from st "
            "interval(2s) order by _wstart",
            "select tbname, bit_or(v) from st partition by tbname order by tbname",
            "select count(*), sum(v), max(v), bit_or(v), bit_and(v), bit_xor(v) from st",
        ]
        for sql in queries:
            tdSql.execute(f"use {DB_MS}")
            tdSql.query(sql)
            multi = list(tdSql.queryResult)
            tdSql.execute(f"use {DB_SS}")
            tdSql.query(sql)
            single = list(tdSql.queryResult)
            assert multi == single, f"{sql}\nmulti={multi}\nsingle={single}"

        # spot check the global numeric and binary results against python computations
        values = [row[1] for row in expected]
        masks = [row[2] for row in expected]
        tdSql.execute(f"use {DB_MS}")
        self._check3(
            "select bit_or(v), bit_and(v), bit_xor(v) from st",
            bit_or(values),
            bit_and(values),
            bit_xor(values),
        )
        self._check3(
            "select bit_or(m), bit_and(m), bit_xor(m) from st",
            bytes_or(masks),
            bytes_and(masks),
            bytes_xor(masks),
        )

        # per group results
        for group in (0, 1):
            group_values = []
            for i in range(6):
                if i % 2 != group:
                    continue
                group_values.extend(value for _, value, _ in self._stage_rows(i))
            if group == 1:
                group_values.append(None)
            tdSql.query(
                f"select bit_or(v), bit_and(v), bit_xor(v) from st group by g "
                f"having g = {group}"
            )
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, bit_or(group_values))
            tdSql.checkData(0, 1, bit_and(group_values))
            tdSql.checkData(0, 2, bit_xor(group_values))

        # many groups keep the same group set and values as the single vgroup twin
        tdSql.execute(f"use {DB_MS}")
        tdSql.execute("create table many (ts timestamp, v int) tags (g int)")
        for i in range(50):
            tdSql.execute(f"create table many_{i} using many tags ({i})")
            tdSql.execute(
                f"insert into many_{i} values ({BASE_MS},{i})"
                f"({BASE_MS + 1000},{i * 2 + 1})"
            )
        tdSql.query("select g, bit_or(v) from many group by g order by g")
        tdSql.checkRows(50)
        tdSql.checkData(0, 1, 0 | 1)
        tdSql.checkData(49, 1, 49 | 99)

        # long binary payloads survive the partial/merge round trip untouched
        tdSql.execute(f"use {DB_MS}")
        tdSql.execute("create stable st_long (ts timestamp, m varbinary(16)) tags (g int)")
        tdSql.execute("create table l1 using st_long tags (1)")
        tdSql.execute("create table l2 using st_long tags (1)")
        long_a = bytes(range(1, 17))
        long_b = bytes([1] * 16)
        tdSql.execute(
            f"insert into l1 values ({BASE_MS},'{hex_literal(long_a)}')"
        )
        tdSql.execute(
            f"insert into l2 values ({BASE_MS},'{hex_literal(long_b)}')"
        )
        tdSql.query("select length(bit_or(m)), bit_or(m) from st_long")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 16)
        tdSql.checkData(0, 1, bytes_or([long_a, long_b]))

    def _stage_rows(self, index):
        for k in range(4):
            yield (
                BASE_MS + k * 1000 + index * 100,
                (index * 37 + k * 11) % 97 - 30,
                None,
            )

    # ---------------------------------- 6.5 tables, super tables, group and windows
    def do_stable_group_windows(self):
        self._use_db()

        tdSql.execute("create stable sm (ts timestamp, v int, st bool) tags (g int)")
        tdSql.execute("create table d1 using sm tags (1)")
        tdSql.execute("create table d2 using sm tags (1)")
        tdSql.execute("create table d3 using sm tags (2)")
        tdSql.execute(
            "insert into d1 values "
            f"('{TS}01.000',5,true)('{TS}05.000',3,false)"
        )
        tdSql.execute(
            "insert into d2 values "
            f"('{TS}02.000',NULL,NULL)('{TS}06.000',NULL,NULL)"
        )
        tdSql.execute(f"insert into d3 values ('{TS}03.000',7,true)")

        # plain table, sub table and super table global aggregation
        self._check3(
            "select bit_or(v), bit_and(v), bit_xor(v) from d1", 7, 1, 6
        )
        self._check3(
            "select bit_or(v), bit_and(v), bit_xor(v) from sm", 7, 1, 1
        )

        # grouping by tag / tbname; the all NULL sub table keeps the neutral value
        tdSql.query("select g, bit_or(v), bit_and(v), bit_xor(v) from sm group by g order by g")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, 7)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(0, 3, 6)
        tdSql.checkData(1, 1, 7)
        tdSql.checkData(1, 2, 7)
        tdSql.checkData(1, 3, 7)

        tdSql.query(
            "select tbname, bit_or(v), bit_and(v), bit_xor(v) from sm "
            "partition by tbname order by tbname"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 1, 7)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(0, 3, 6)
        tdSql.checkData(1, 1, 0)
        tdSql.checkData(1, 2, MAX_U64)
        tdSql.checkData(1, 3, 0)
        tdSql.checkData(2, 1, 7)

        tdSql.query("select g, st, bit_or(v) from sm group by g, st order by g, st")
        tdSql.checkRows(4)

        # a tag value without rows never produces a group
        tdSql.query("select g, bit_or(v) from sm where g = 9 group by g")
        tdSql.checkRows(0)

        # interval / sliding windows are independent of each other
        tdSql.query(
            "select _wstart, bit_or(v), bit_and(v), bit_xor(v) from sm "
            "interval(2s) order by _wstart"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, 5)
        tdSql.checkData(0, 2, 5)
        tdSql.checkData(0, 3, 5)
        tdSql.checkData(1, 1, 7)
        tdSql.checkData(2, 1, 3)
        tdSql.checkData(3, 1, 0)
        tdSql.checkData(3, 2, MAX_U64)
        tdSql.checkData(3, 3, 0)

        tdSql.query(
            "select _wstart, bit_or(v) from sm interval(2s) sliding(1s) order by _wstart"
        )
        tdSql.checkRows(7)
        tdSql.checkData(0, 1, 5)
        tdSql.checkData(1, 1, 5)
        tdSql.checkData(2, 1, 7)
        tdSql.checkData(4, 1, 3)
        tdSql.checkData(6, 1, 0)

        # session / state / event / count / external windows
        tdSql.query("select _wstart, bit_or(v) from sm session(ts, 1s) order by _wstart")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, 7)
        tdSql.checkData(1, 1, 3)

        tdSql.query("select _wstart, bit_or(v) from sm state_window(st) order by _wstart")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, 7)
        tdSql.checkData(1, 1, 3)

        tdSql.query(
            "select _wstart, bit_or(v) from sm "
            "event_window start with st = true end with st = false order by _wstart"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, 7)

        tdSql.query("select _wstart, bit_or(v) from sm count_window(2) order by _wstart")
        tdSql.checkRows(3)
        tdSql.checkData(0, 1, 5)
        tdSql.checkData(1, 1, 7)
        tdSql.checkData(2, 1, 0)

        tdSql.execute("create table ext_win (ts timestamp, end_ts timestamp)")
        tdSql.execute(
            f"insert into ext_win values ('{TS}01.000','{TS}04.000')"
            f"('{TS}04.000','{TS}08.000')"
        )
        tdSql.query(
            "select bit_or(v), bit_and(v), bit_xor(v) from sm "
            "external_window((select ts, end_ts from ext_win order by ts) w)"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 7)
        tdSql.checkData(1, 0, 3)

        # FILL supplies the value of untriggered windows and overrides the aggregate result
        tdSql.query(
            "select _wstart, bit_or(v), bit_and(v) from sm "
            f"where ts >= '{TS}00.000' and ts <= '{TS}10.000' "
            "interval(2s) fill(value, 0, 18446744073709551615) order by _wstart"
        )
        tdSql.checkRows(6)
        tdSql.checkData(4, 1, 0)
        tdSql.checkData(4, 2, MAX_U64)

        # binary mode inside windows; NULL fill keeps NULL
        tdSql.execute("create stable sbm (ts timestamp, m varbinary(2)) tags (g int)")
        tdSql.execute("create table b1 using sbm tags (1)")
        tdSql.execute("create table b2 using sbm tags (2)")
        tdSql.execute(
            f"insert into b1 values ('{TS}01.000','{hex_literal(b'\x0a\x0b')}')"
            f"('{TS}05.000','{hex_literal(b'\x0c\x0d')}')"
        )
        tdSql.execute(f"insert into b2 values ('{TS}01.000',NULL)")
        tdSql.query(
            "select _wstart, bit_or(m), bit_and(m) from sbm interval(2s) order by _wstart"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, b"\x0a\x0b")
        tdSql.checkData(1, 1, b"\x0c\x0d")

        tdSql.query(
            "select _wstart, bit_or(m) from sbm "
            f"where ts >= '{TS}00.000' and ts <= '{TS}06.000' "
            "interval(2s) fill(null) order by _wstart"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, b"\x0a\x0b")
        tdSql.checkData(3, 1, None)

        tdSql.query("select g, bit_or(m) from sbm group by g order by g")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, b"\x0e\x0f")
        tdSql.checkData(1, 1, None)

    # --------------------------------------------- 6.6 query composition
    def do_query_composition(self):
        self._use_db()

        tdSql.execute("create stable sm (ts timestamp, v int, m varbinary(2)) tags (g int)")
        for group in (1, 2, 3):
            tdSql.execute(f"create table c{group} using sm tags ({group})")
            tdSql.execute(
                f"insert into c{group} values "
                f"('{TS}01.000',{group},'{hex_literal(bytes([group, group]))}')"
            )
        tdSql.execute(
            f"insert into c1 values ('{TS}02.000',{1 | 4},'{hex_literal(bytes([1 | 4, 1]))}')"
        )

        tdSql.query(
            "select g, bit_or(v) from sm where v >= 1 group by g "
            "having bit_or(v) > 0 order by bit_or(v) desc limit 2"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 5)

        tdSql.query(
            "select * from (select g, bit_or(v) as b from sm group by g) where b > 3 order by g"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 5)

        tdSql.query("select count(*), sum(v), max(v), bit_xor(v) from sm")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 4)
        tdSql.checkData(0, 3, 1 ^ 5 ^ 2 ^ 3)

        tdSql.query("select _wstart, bit_or(v) from sm interval(1s) order by _wstart")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, 1 | 2 | 3)
        tdSql.checkData(1, 1, 5)

        tdSql.query(
            "select bit_or(v) as x from sm union all select bit_and(v) as x from sm order by x"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(1, 0, 7)

        # binary results keep their length through a sub query, UNION ALL and comparison
        tdSql.query(
            "select b from (select bit_or(m) as b from sm group by g) "
            "where b is not null order by length(b)"
        )
        tdSql.checkRows(3)
        tdSql.query("select length(bit_or(m)) from sm")
        tdSql.checkData(0, 0, 2)
        tdSql.query(
            "select bit_or(m) as x from sm union all select bit_and(m) as x from sm order by x"
        )
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, b"\x00\x00")
        tdSql.checkData(1, 0, b"\x07\x03")

        tdSql.query(
            "select g, bit_or(m) from sm group by g having bit_or(m) is not null "
            "order by bit_or(m)"
        )
        tdSql.checkRows(3)

    # --------------------------------------------------------- 6.7 error handling
    def do_errors(self):
        self._use_db()

        tdSql.execute(
            "create table t_err (ts timestamp, v int, f float, d double, "
            "dc decimal(10,2), s varchar(8), n nchar(8), b binary(8), "
            "g geometry(64), ts2 timestamp)"
        )
        tdSql.execute(
            "insert into t_err values "
            f"('{TS}01.000',1,1.5,1.5,1.5,'a','a','a','POINT(1 1)','{TS}01.000')"
        )

        for sql in (
            "select bit_or() from t_err",
            "select bit_or(v, v) from t_err",
            "select bit_xor(v, v, v) from t_err",
        ):
            tdSql.error(sql, expectedErrno=0x2801)

        for column in ("f", "d", "dc", "s", "n", "b", "g", "ts2"):
            for func in ("bit_and", "bit_or", "bit_xor"):
                tdSql.error(f"select {func}({column}) from t_err", expectedErrno=0x2802)

        # JSON is only valid as a tag; it is rejected as a bit aggregate argument as well
        tdSql.execute("create stable st_json (ts timestamp, v int) tags (jt json)")
        tdSql.execute("create table d_json using st_json tags ('{\"a\":1}')")
        tdSql.error("select bit_or(jt) from st_json", expectedErrno=0x2802)

        # explicit CAST makes the numeric and binary paths reachable
        tdSql.query("select bit_or(cast(f as bigint)) from t_err")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.query("select bit_or(cast(s as varbinary(8))) from t_err")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, b"a")

        for sql in (
            "select bit_or(distinct v) from t_err",
            "select bit_and(distinct v) from t_err",
            "select bit_xor(distinct v) from t_err",
        ):
            tdSql.error(sql, expectedErrno=0x26B4)

        tdSql.error("select bit_or(v) over(partition by v) from t_err", expectedErrno=0x26B6)

        # function names are case insensitive
        for name in ("bit_or", "BIT_OR", "Bit_Or"):
            tdSql.query(f"select {name}(v) from t_err")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 1)

        # an unknown function name is rejected before the builtin lookup
        tdSql.error("select bit_none(v) from t_err", expectedErrno=0x374)
        tdSql.error("select bit_or(no_such_column) from t_err", expectedErrno=0x2602)

    # --------------------------------------------- 6.6 parameterised execution
    def do_prepared_statement(self):
        # Statement2 binding keeps its own statement handle on the cursor, so this check runs
        # last and reconnects afterwards to leave a clean cursor behind.
        db = "test_bit_agg_stmt"
        self._use_db(db)
        tdSql.execute("create table t_stmt (ts timestamp, v int, g int)")
        tdSql.execute(
            "insert into t_stmt values "
            f"('{TS}01.000',1,1)('{TS}02.000',5,1)"
            f"('{TS}03.000',2,2)('{TS}04.000',3,3)"
        )

        tdSql.query("select bit_or(v), bit_and(v) from t_stmt where g >= 2")
        tdSql.checkRows(1)
        expected = list(tdSql.queryResult)

        tdSql.connect()
        tdSql.execute(f"use {db}")
        for _ in range(2):
            tdSql.cursor.execute(
                "select bit_or(v), bit_and(v) from t_stmt where g >= ?", [[2]]
            )
            assert list(tdSql.cursor.fetchall()) == expected, expected

        tdSql.connect()
        tdSql.execute(f"drop database if exists {db}")

    # ------------------------------------ constant argument materialisation
    def do_constant_args(self):
        # doCreateConstantValColumnInfo() materialises a single-parameter function's constant
        # argument as a per-row column. Every aggregate with a constant argument goes through it,
        # so pin the fixed behaviour down for the shared path as well, not only for the three
        # bitwise aggregates.
        db = "test_bit_agg_const"
        self._use_db(db)
        tdSql.execute("create table t_const (ts timestamp, v int)")
        self._insert("t_const", [(f"{TS}01.000", 1), (f"{TS}02.000", 2), (f"{TS}03.000", 3)])

        tdSql.query("select sum(cast(1 as int)), count(null), min(cast('abc' as varchar(8))) from t_const")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 3)
        tdSql.checkData(0, 1, 0)
        tdSql.checkData(0, 2, "abc")

        # Reusing the materialised column across blocks must not grow variable-length values.
        tdSql.execute("create table t_const_big (ts timestamp, v int)")
        for batch in range(3):
            rows = " ".join(
                f"('{TS}{batch:02d}.{i:03d}',{batch * 1000 + i})" for i in range(1000)
            )
            tdSql.execute(f"insert into t_const_big values {rows}")
        tdSql.query(
            "select count(*), min(cast('abcdef' as varchar(20))), "
            "length(min(cast('abcdef' as varchar(20)))) from t_const_big"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 3000)
        tdSql.checkData(0, 1, "abcdef")
        tdSql.checkData(0, 2, 6)

        tdSql.execute(f"drop database if exists {db}")

    # ------------------------------------------------------------------ entry
    def test_fun_agg_bit(self):
        """Verify the MySQL compatible bitwise aggregate functions.

        1. Cover BIT_AND/BIT_OR/BIT_XOR numeric semantics, NULL handling, neutral values,
           empty input and the countAlwaysReturnValue switch.
        2. Cover VARBINARY/BLOB/MEDIUMBLOB byte wise evaluation, the equal length rule and
           NULL results for empty input.
        3. Cover integer/BOOL type handling, UBIGINT return type and sign extension.
        4. Cover partial/merge multi stage aggregation on a two vgroup database.
        5. Cover super tables, tag grouping, partition by tbname and all window types.
        6. Cover query composition, DISTINCT/OVER rejection and parameter validation.

        Catalog:
            - Functions/Aggregate

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: TS-7172516673

        History:
            - 2026-11-26 Bomin Zhang Added bitwise aggregate coverage from FS/TS
        """
        self.do_numeric_basic()
        self.do_binary_basic()
        self.do_binary_length_and_null()
        self.do_types_and_values()
        self.do_multistage()
        self.do_stable_group_windows()
        self.do_query_composition()
        self.do_errors()
        self.do_constant_args()
        self.do_prepared_statement()

        tdSql.execute(f"drop database if exists {DB}")
        tdSql.execute(f"drop database if exists {DB_MS}")
        tdSql.execute(f"drop database if exists {DB_SS}")
        tdLog.success(f"{__file__} executed")

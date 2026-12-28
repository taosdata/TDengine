from new_test_framework.utils import tdSql
import ctypes
import time
import taos
from taos.cinterface import _libtaos
from taos.tmq import Consumer


class _RawData(ctypes.Structure):
    _fields_ = [
        ("raw", ctypes.c_void_p),
        ("raw_len", ctypes.c_uint32),
        ("raw_type", ctypes.c_uint16),
    ]


class TestCheckSchema:
    def _next_data(self, consumer):
        deadline = time.time() + 20
        while time.time() < deadline:
            result = consumer.poll(1)
            if not result:
                continue
            if result.error():
                raise AssertionError(str(result.error()))
            if result.value():
                return result
        raise AssertionError("tmq poll timeout")

    def _write_raw(self, conn, result, patch=None):
        raw = _RawData()
        assert _libtaos.tmq_get_raw(result.msg, ctypes.byref(raw)) == 0
        try:
            if patch is not None:
                buf = (ctypes.c_ubyte * raw.raw_len).from_address(raw.raw)
                data = bytearray(buf)
                idx = data.find(patch[0])
                assert idx >= 0
                data[idx:idx + len(patch[0])] = patch[1]
                for i, b in enumerate(data):
                    buf[i] = b
            return _libtaos.tmq_write_raw(conn._conn, raw)
        finally:
            _libtaos.tmq_free_raw(raw)

    def test_check_schema(self):
        """Raw schema checks reject type, decimal, varchar, blob and width mismatches.

        Insert source rows with stmt2, replay TMQ raw blocks into destination tables
        whose schema differs, and confirm destination rows stay unchanged after
        checkSchema rejects the mismatched type, decimal, varchar, blob or int width.

        Since: v3.3.6.0

        Labels: common,ci
        """
        _libtaos.tmq_get_raw.argtypes = [ctypes.c_void_p, ctypes.POINTER(_RawData)]
        _libtaos.tmq_get_raw.restype = ctypes.c_int32
        _libtaos.tmq_write_raw.argtypes = [ctypes.c_void_p, _RawData]
        _libtaos.tmq_write_raw.restype = ctypes.c_int32
        _libtaos.tmq_free_raw.argtypes = [_RawData]
        _libtaos.tmq_free_raw.restype = None

        tdSql.execute("drop topic if exists chk_schema_tp")
        tdSql.execute("drop database if exists chk_schema_src")
        tdSql.execute("drop database if exists chk_schema_dst")
        tdSql.execute("create database chk_schema_src vgroups 1 wal_retention_period 3600")
        tdSql.execute("create database chk_schema_dst vgroups 1")
        tdSql.execute("create table chk_schema_src.st_i (ts timestamp, v int) tags (tg int)")
        tdSql.execute("create table chk_schema_src.ct_i using chk_schema_src.st_i tags (1)")
        tdSql.execute("create table chk_schema_dst.ct_i (ts timestamp, v int)")
        tdSql.execute("create table chk_schema_src.st_s (ts timestamp, s varchar(8)) tags (tg int)")
        tdSql.execute("create table chk_schema_src.ct_s using chk_schema_src.st_s tags (1)")
        tdSql.execute("create table chk_schema_dst.ct_s (ts timestamp, s varchar(8))")
        tdSql.execute("create table chk_schema_src.dt (ts timestamp, d decimal(10,2))")
        tdSql.execute("create table chk_schema_dst.dt (ts timestamp, d decimal(10,2))")
        tdSql.execute("create table chk_schema_src.bt (ts timestamp, b blob)")
        tdSql.execute("create table chk_schema_dst.bt (ts timestamp, b blob)")
        tdSql.execute("create topic chk_schema_tp with meta as database chk_schema_src")

        conn_src = taos.connect(database="chk_schema_src")
        conn_dst = taos.connect(database="chk_schema_dst")
        consumer = Consumer({
            "group.id": "g_chk_schema",
            "td.connect.user": "root",
            "td.connect.pass": "taosdata",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": "false",
            "min.poll.rows": "1",
            "msg.with.table.name": "true",
        })
        consumer.subscribe(["chk_schema_tp"])

        stmt = conn_src.statement2("insert into ? using st_i tags(1) values(?, ?)")
        stmt.bind_param(["ct_i"], None, [[["2024-01-01 00:00:01.000"], [11]]])
        stmt.execute()
        stmt.close()
        result = self._next_data(consumer)
        assert self._write_raw(conn_dst, result) == 0
        tdSql.query("select v from chk_schema_dst.ct_i")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 11)

        tdSql.execute("drop table chk_schema_src.ct_i")
        tdSql.execute("drop table chk_schema_src.st_i")
        tdSql.execute("create table chk_schema_src.st_b (ts timestamp, v bigint) tags (tg int)")
        tdSql.execute("create table chk_schema_src.ct_i using chk_schema_src.st_b tags (1)")
        stmt = conn_src.statement2("insert into ? using st_b tags(1) values(?, ?)")
        stmt.bind_param(["ct_i"], None, [[["2024-01-01 00:00:02.000"], [22]]])
        stmt.execute()
        stmt.close()
        result = self._next_data(consumer)
        assert self._write_raw(conn_dst, result) != 0
        tdSql.query("select v from chk_schema_dst.ct_i")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 11)

        tdSql.execute("create table chk_schema_dst.ct_n (ts timestamp, v int)")
        tdSql.execute("drop table chk_schema_src.ct_i")
        tdSql.execute("drop table chk_schema_src.st_b")
        tdSql.execute("create table chk_schema_src.st_i (ts timestamp, v int) tags (tg int)")
        tdSql.execute("create table chk_schema_src.ct_n using chk_schema_src.st_i tags (1)")
        stmt = conn_src.statement2("insert into ? using st_i tags(1) values(?, ?)")
        stmt.bind_param(["ct_n"], None, [[["2024-01-01 00:00:03.000"], [33]]])
        stmt.execute()
        stmt.close()
        result = self._next_data(consumer)
        needle = bytes([4]) + (4).to_bytes(4, "little")
        patched = bytes([4]) + (8).to_bytes(4, "little")
        assert self._write_raw(conn_dst, result, (needle, patched)) != 0
        tdSql.query("select v from chk_schema_dst.ct_n")
        tdSql.checkRows(0)
        assert self._write_raw(conn_dst, result) == 0
        tdSql.query("select v from chk_schema_dst.ct_n")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 33)
        stmt = conn_src.statement2("insert into ? using st_i tags(1) values(?, ?)")
        stmt.bind_param(["ct_n"], None, [[["2024-01-01 00:00:04.000"], [34]]])
        stmt.execute()
        stmt.close()
        result = self._next_data(consumer)
        assert self._write_raw(conn_dst, result, (needle, patched)) != 0
        tdSql.query("select v from chk_schema_dst.ct_n")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 33)

        stmt = conn_src.statement2("insert into ? using st_s tags(1) values(?, ?)")
        stmt.bind_param(["ct_s"], None, [[["2024-01-01 00:00:05.000"], ["abcd"]]])
        stmt.execute()
        stmt.close()
        result = self._next_data(consumer)
        assert self._write_raw(conn_dst, result) == 0
        tdSql.query("select s from chk_schema_dst.ct_s")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "abcd")
        tdSql.execute("drop table chk_schema_src.ct_s")
        tdSql.execute("drop table chk_schema_src.st_s")
        tdSql.execute("create table chk_schema_src.st_w (ts timestamp, s varchar(32)) tags (tg int)")
        tdSql.execute("create table chk_schema_src.ct_s using chk_schema_src.st_w tags (1)")
        stmt = conn_src.statement2("insert into ? using st_w tags(1) values(?, ?)")
        stmt.bind_param(["ct_s"], None, [[["2024-01-01 00:00:06.000"], ["abcdefghijklmnop"]]])
        stmt.execute()
        stmt.close()
        result = self._next_data(consumer)
        assert self._write_raw(conn_dst, result) != 0
        tdSql.query("select s from chk_schema_dst.ct_s")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "abcd")

        tdSql.execute("insert into chk_schema_src.dt values ('2024-01-01 00:00:00.000', 12.34)")
        result = self._next_data(consumer)
        assert self._write_raw(conn_dst, result) == 0
        tdSql.query("select d from chk_schema_dst.dt")
        tdSql.checkRows(1)
        tdSql.execute("drop table chk_schema_src.dt")
        tdSql.execute("create table chk_schema_src.dt (ts timestamp, d decimal(10,4))")
        tdSql.execute("insert into chk_schema_src.dt values ('2024-01-01 00:00:01.000', 56.7890)")
        result = self._next_data(consumer)
        assert self._write_raw(conn_dst, result) != 0
        tdSql.query("select d from chk_schema_dst.dt")
        tdSql.checkRows(1)

        tdSql.execute("insert into chk_schema_src.bt values ('2024-01-01 00:00:00.000', 'aa')")
        result = self._next_data(consumer)
        blob_needle = bytes([18]) + (5).to_bytes(4, "little")
        blob_patch = bytes([18]) + (16777216).to_bytes(4, "little")
        assert self._write_raw(conn_dst, result, (blob_needle, blob_patch)) != 0
        tdSql.query("select b from chk_schema_dst.bt")
        tdSql.checkRows(0)

        consumer.close()
        conn_src.close()
        conn_dst.close()
        tdSql.execute("drop topic if exists chk_schema_tp")
        tdSql.execute("drop database if exists chk_schema_src")
        tdSql.execute("drop database if exists chk_schema_dst")

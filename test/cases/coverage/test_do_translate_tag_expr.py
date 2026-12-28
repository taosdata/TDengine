from new_test_framework.utils import tdSql
import time
from taos.tmq import Consumer


class TestDoTranslateTagExpr:
    def _poll(self, consumer, expect):
        got = []
        deadline = time.time() + 30
        idle = 0
        while time.time() < deadline:
            msg = consumer.poll(1)
            if not msg:
                idle += 1
                if expect is not None and expect in got and idle >= 2:
                    break
                if expect is None and idle >= 3:
                    break
                if not got and idle >= 15:
                    break
                continue
            idle = 0
            if msg.error() is not None:
                continue
            val = msg.value()
            if not val:
                continue
            for block in val:
                for row in block.fetchall():
                    got.append(row[0])
        return got

    def _run_topic(self, topic, group, query, init_v, creates, inserts, keep_v, skip_v):
        tdSql.execute("drop topic if exists %s" % topic)
        tdSql.execute("create topic %s as %s" % (topic, query))
        consumer = Consumer({
            "group.id": group,
            "td.connect.user": "root",
            "td.connect.pass": "taosdata",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": "true",
        })
        try:
            consumer.subscribe([topic])
            time.sleep(1)
            first = self._poll(consumer, init_v)
            if init_v is not None:
                assert init_v in first
            for sql in creates:
                tdSql.execute(sql)
            for sql in inserts:
                tdSql.execute(sql)
            got = self._poll(consumer, keep_v)
            assert keep_v in got
            assert skip_v not in got
        finally:
            consumer.close()
            tdSql.execute("drop topic if exists %s" % topic)

    def test_do_translate_tag_expr(self):
        """Rewrite tag and tbname expressions when TMQ qualifies new child tables.

        Subscribe query topics filtered by int, varchar, nchar, null, tbname and
        json tags, then create child tables after subscribe so isQualifiedTable
        translates those expressions and only matching rows are consumed.

        Since: v3.3.6.0

        Labels: common,ci
        """
        db = "tte_db"
        tdSql.execute("drop topic if exists tp_gid")
        tdSql.execute("drop topic if exists tp_loc")
        tdSql.execute("drop topic if exists tp_nc")
        tdSql.execute("drop topic if exists tp_null")
        tdSql.execute("drop topic if exists tp_tb")
        tdSql.execute("drop topic if exists tp_json")
        tdSql.execute("drop topic if exists tp_jnull")
        tdSql.execute("drop database if exists %s" % db)
        tdSql.execute("create database %s vgroups 1 wal_retention_period 3600" % db)
        tdSql.execute("use %s" % db)
        tdSql.execute(
            "create stable stb (ts timestamp, v int) tags (gid int, loc varchar(16), nc nchar(16))"
        )
        tdSql.execute("create table c0 using stb tags (1, 'aa', 'nn')")
        tdSql.execute("insert into c0 values ('2024-01-01 00:00:00.000', 10)")
        tdSql.execute("create table c1 using stb tags (2, 'bb', 'mm')")
        tdSql.execute("insert into c1 values ('2024-01-01 00:00:00.000', 20)")
        tdSql.execute("create table cnull using stb tags (3, NULL, NULL)")
        tdSql.execute("insert into cnull values ('2024-01-01 00:00:00.000', 30)")
        tdSql.execute("create stable jst (ts timestamp, v int) tags (jtag json)")
        tdSql.execute("create table j0 using jst tags ('{\"k\":1}')")
        tdSql.execute("insert into j0 values ('2024-01-01 00:00:00.000', 40)")
        tdSql.execute("create table jx using jst tags ('{\"k\":9}')")
        tdSql.execute("insert into jx values ('2024-01-01 00:00:00.000', 90)")
        tdSql.query("select v from stb")
        tdSql.checkRows(3)
        tdSql.query("select v from jst")
        tdSql.checkRows(2)

        self._run_topic(
            "tp_gid",
            "g_tte_gid",
            "select v from %s.stb where gid = 1" % db,
            10,
            [
                "create table g_keep using stb tags (1, 'aa', 'nn')",
                "create table g_skip using stb tags (2, 'bb', 'mm')",
            ],
            [
                "insert into g_keep values ('2024-01-01 00:00:01.000', 11)",
                "insert into g_skip values ('2024-01-01 00:00:01.000', 21)",
            ],
            11,
            21,
        )
        self._run_topic(
            "tp_loc",
            "g_tte_loc",
            "select v from %s.stb where loc = 'aa'" % db,
            10,
            [
                "create table l_keep using stb tags (1, 'aa', 'nn')",
                "create table l_skip using stb tags (2, 'bb', 'mm')",
            ],
            [
                "insert into l_keep values ('2024-01-01 00:00:02.000', 12)",
                "insert into l_skip values ('2024-01-01 00:00:02.000', 22)",
            ],
            12,
            22,
        )
        self._run_topic(
            "tp_nc",
            "g_tte_nc",
            "select v from %s.stb where nc = 'nn'" % db,
            10,
            [
                "create table n_keep using stb tags (1, 'aa', 'nn')",
                "create table n_skip using stb tags (2, 'bb', 'mm')",
            ],
            [
                "insert into n_keep values ('2024-01-01 00:00:03.000', 13)",
                "insert into n_skip values ('2024-01-01 00:00:03.000', 23)",
            ],
            13,
            23,
        )
        self._run_topic(
            "tp_null",
            "g_tte_null",
            "select v from %s.stb where loc is null" % db,
            30,
            [
                "create table z_keep using stb tags (4, NULL, NULL)",
                "create table z_skip using stb tags (5, 'cc', 'oo')",
            ],
            [
                "insert into z_keep values ('2024-01-01 00:00:04.000', 14)",
                "insert into z_skip values ('2024-01-01 00:00:04.000', 24)",
            ],
            14,
            24,
        )
        self._run_topic(
            "tp_tb",
            "g_tte_tb",
            "select v from %s.stb where tbname = 'tb_keep'" % db,
            None,
            [
                "create table tb_keep using stb tags (1, 'aa', 'nn')",
                "create table tb_skip using stb tags (1, 'aa', 'nn')",
            ],
            [
                "insert into tb_keep values ('2024-01-01 00:00:05.000', 15)",
                "insert into tb_skip values ('2024-01-01 00:00:05.000', 25)",
            ],
            15,
            25,
        )
        self._run_topic(
            "tp_json",
            "g_tte_json",
            "select v from %s.jst where jtag->'k' = 1" % db,
            40,
            [
                "create table j_keep using jst tags ('{\"k\":1}')",
                "create table j_skip using jst tags ('{\"k\":2}')",
            ],
            [
                "insert into j_keep values ('2024-01-01 00:00:06.000', 41)",
                "insert into j_skip values ('2024-01-01 00:00:06.000', 42)",
            ],
            41,
            42,
        )
        self._run_topic(
            "tp_jnull",
            "g_tte_jnull",
            "select v from %s.jst where jtag is not null" % db,
            40,
            [
                "create table jn_keep using jst tags ('{\"k\":1}')",
                "create table jn_skip using jst tags (NULL)",
            ],
            [
                "insert into jn_keep values ('2024-01-01 00:00:07.000', 43)",
                "insert into jn_skip values ('2024-01-01 00:00:07.000', 44)",
            ],
            43,
            44,
        )

        tdSql.query("select v from stb where gid = 1")
        gid_vals = [tdSql.getData(i, 0) for i in range(tdSql.getRows())]
        assert 11 in gid_vals
        assert 15 in gid_vals
        tdSql.query("select v from jst where jtag->'k' = 1")
        json_vals = [tdSql.getData(i, 0) for i in range(tdSql.getRows())]
        assert 40 in json_vals
        assert 41 in json_vals
        assert 43 in json_vals
        assert 42 not in json_vals
        tdSql.execute("drop database if exists %s" % db)

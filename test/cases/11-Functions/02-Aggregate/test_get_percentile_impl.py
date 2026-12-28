from new_test_framework.utils import tdSql

class TestGetPercentileImpl:
    def _ts(self, i):
        ms = i % 1000
        s = i // 1000
        sec = s % 60
        minute = (s // 60) % 60
        hour = s // 3600
        return "2024-01-01 %02d:%02d:%02d.%03d" % (hour, minute, sec, ms)

    def _insert_values(self, table, values):
        batch = []
        for i, v in enumerate(values):
            batch.append("('%s', %s)" % (self._ts(i), v))
            if len(batch) >= 1000:
                tdSql.execute("insert into %s values %s" % (table, " ".join(batch)))
                batch = []
        if batch:
            tdSql.execute("insert into %s values %s" % (table, " ".join(batch)))

    def test_get_percentile_impl(self):
        """Compute percentile on signed and unsigned columns

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists db_gpi")
        tdSql.execute("create database db_gpi")
        tdSql.execute("use db_gpi")

        tdSql.execute("create table db_gpi.tu (ts timestamp, v int unsigned)")
        unsigned_vals = []
        for i in range(50000):
            unsigned_vals.append(i % 50)
        for i in range(50000):
            unsigned_vals.append(100000 + (i % 50))
        self._insert_values("db_gpi.tu", unsigned_vals)
        tdSql.query("select percentile(v, 50) from db_gpi.tu")
        tdSql.checkRows(1)
        unsigned_got = float(tdSql.queryResult[0][0])
        assert abs(unsigned_got - 50024.5) < 1e-4

        tdSql.execute("create table db_gpi.ti (ts timestamp, v double)")
        identical_vals = [0.0]
        for i in range(250000):
            identical_vals.append(1000000.0)
        identical_vals.append(2000000.0)
        self._insert_values("db_gpi.ti", identical_vals)
        tdSql.query("select percentile(v, 50) from db_gpi.ti")
        tdSql.checkRows(1)
        identical_got = float(tdSql.queryResult[0][0])
        assert abs(identical_got - 1000000.0) < 1e-6

        tdSql.execute("create table db_gpi.ts (ts timestamp, v double)")
        split_vals = [0.0]
        for i in range(250000):
            split_vals.append(900000.0 + (i % 100))
        split_vals.append(2000000.0)
        self._insert_values("db_gpi.ts", split_vals)
        tdSql.query("select percentile(v, 50) from db_gpi.ts")
        tdSql.checkRows(1)
        split_got = float(tdSql.queryResult[0][0])
        assert split_got > 900000.0
        assert split_got < 900100.0
        assert abs(split_got - 900049.5) < 1.0

        tdSql.execute("drop database if exists db_gpi")

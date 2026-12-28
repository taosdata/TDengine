from new_test_framework.utils import tdSql


class TestFuncInputGetNextRowDescPk:
    def _fmt_ts(self, offset_sec):
        minute = offset_sec // 60
        sec = offset_sec % 60
        hour = minute // 60
        minute = minute % 60
        return "2024-01-01 %02d:%02d:%02d.000" % (hour, minute, sec)

    def _insert_rows(self, table, rows):
        batch = []
        for row in rows:
            batch.append(row)
            if len(batch) >= 200:
                tdSql.execute("insert into %s values %s" % (table, " ".join(batch)))
                batch = []
        if batch:
            tdSql.execute("insert into %s values %s" % (table, " ".join(batch)))

    def _query_desc_pk(self, table):
        tdSql.query("select last(v), irate(v), twa(v) from %s" % table)
        tdSql.checkRows(1)
        tdSql.query("select ts, lag(v, 1) from %s order by ts desc" % table)
        tdSql.query("select ts, lead(v, 1) from %s order by ts desc" % table)
        tdSql.query("select ts, fill_forward(v) from %s order by ts desc" % table)
        tdSql.query("select ts, diff(v) from %s order by ts desc" % table)
        tdSql.query("select ts, derivative(v, 1s, 0) from %s order by ts desc" % table)

    def test_func_input_get_next_row_desc_pk(self):
        """Cover descending primary-key input row iteration.

        Build primary-key tables whose duplicate timestamps span query blocks,
        then run descending timeline functions so cached previous rows, block
        continuation, and the final drained row are all visible in results.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists cov_desc_pk")
        tdSql.execute("create database cov_desc_pk vgroups 1 minrows 100 maxrows 256")
        tdSql.execute("use cov_desc_pk")

        tdSql.execute("create table t_empty (ts timestamp, pk int primary key, v int)")
        tdSql.query("select last(v), irate(v), twa(v) from t_empty")

        tdSql.execute("create table t_bound (ts timestamp, pk int primary key, v int)")
        bound_rows = []
        for i in range(600):
            val = "NULL" if i in (255, 256) else str(i + 1)
            bound_rows.append("('%s', 1, %s)" % (self._fmt_ts(i), val))
        self._insert_rows("t_bound", bound_rows)
        tdSql.execute("flush database cov_desc_pk")
        self._query_desc_pk("t_bound")

        tdSql.execute("create table t_span (ts timestamp, pk int primary key, v int)")
        span_rows = []
        for i in range(20):
            span_rows.append("('%s', 1, %d)" % (self._fmt_ts(i), i + 1))
        for pk in range(1, 401):
            val = "NULL" if pk == 400 else "10"
            span_rows.append("('%s', %d, %s)" % (self._fmt_ts(100), pk, val))
        for i in range(20):
            span_rows.append("('%s', 1, %d)" % (self._fmt_ts(200 + i), 20 + i))
        self._insert_rows("t_span", span_rows)
        tdSql.execute("flush database cov_desc_pk")
        self._query_desc_pk("t_span")

        tdSql.execute("create table t_full (ts timestamp, pk int primary key, v int)")
        full_rows = []
        for pk in range(1, 801):
            val = "NULL" if pk == 800 else str(pk)
            full_rows.append("('%s', %d, %s)" % (self._fmt_ts(0), pk, val))
        for i in range(10):
            full_rows.append("('%s', 1, %d)" % (self._fmt_ts(1000 + i), 100 + i))
        self._insert_rows("t_full", full_rows)
        tdSql.execute("flush database cov_desc_pk")
        self._query_desc_pk("t_full")

        tdSql.execute("create table t_dup (ts timestamp, pk int primary key, v int)")
        tdSql.execute("insert into t_dup values ('2024-01-01 00:00:00.000', 1, 10) ('2024-01-01 00:00:00.000', 2, 99)")
        tdSql.execute("insert into t_dup values ('2024-01-01 00:00:01.000', 1, 16) ('2024-01-01 00:00:01.000', 3, 88)")
        tdSql.execute("insert into t_dup values ('2024-01-01 00:00:02.000', 1, 19) ('2024-01-01 00:00:02.000', 4, 77)")
        tdSql.execute("insert into t_dup values ('2024-01-01 00:00:03.000', 1, NULL) ('2024-01-01 00:00:03.000', 2, 66)")
        self._query_desc_pk("t_dup")

        tdSql.execute("create table t_vc (ts timestamp, pk varchar(16) primary key, v int)")
        tdSql.execute("insert into t_vc values ('2024-01-01 00:00:00.000', 'a1', 5) ('2024-01-01 00:00:00.000', 'a2', 50)")
        tdSql.execute("insert into t_vc values ('2024-01-01 00:00:01.000', 'b1', 9) ('2024-01-01 00:00:01.000', 'b2', 90)")
        vc_rows = []
        for pk in range(1, 301):
            vc_rows.append("('%s', 'k%03d', %d)" % (self._fmt_ts(10), pk, pk))
        self._insert_rows("t_vc", vc_rows)
        tdSql.execute("flush database cov_desc_pk")
        self._query_desc_pk("t_vc")

        tdSql.execute("create table st (ts timestamp, pk int primary key, v int) tags (g int)")
        tdSql.execute("create table ct1 using st tags (1)")
        tdSql.execute("insert into ct1 values ('2024-01-01 00:00:00.000', 1, 3) ('2024-01-01 00:00:00.000', 2, 30)")
        tdSql.execute("insert into ct1 values ('2024-01-01 00:00:02.000', 1, 11) ('2024-01-01 00:00:02.000', 2, 40)")
        ct_rows = []
        for pk in range(1, 301):
            ct_rows.append("('%s', %d, %d)" % (self._fmt_ts(20), pk, pk))
        self._insert_rows("ct1", ct_rows)
        tdSql.execute("flush database cov_desc_pk")
        self._query_desc_pk("ct1")
        tdSql.query("select last(v), irate(v), twa(v) from st partition by tbname")

        tdSql.execute("drop database cov_desc_pk")

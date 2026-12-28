from new_test_framework.utils import tdSql


class TestHJoinLaunchPrimExpr:
    def test_hjoin_prim_expr(self):
        """Hash join primary expressions scale and truncate timestamps.

        Create millisecond, microsecond, and nanosecond tables whose keep
        window accepts epoch timestamps, then run hash joins on timestamp
        scale, constant primary keys, timetruncate, week truncate,
        fixed-offset timezone truncate, and IANA timezone truncate,
        including null timestamp inputs from full joins.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists cov_hjp_ms")
        tdSql.execute("drop database if exists cov_hjp_us")
        tdSql.execute("drop database if exists cov_hjp_ns")
        tdSql.execute("create database cov_hjp_ms precision 'ms' keep 36500")
        tdSql.execute("create database cov_hjp_us precision 'us' keep 36500")
        tdSql.execute("create database cov_hjp_ns precision 'ns' keep 36500")
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.execute("SET FIRST_DAY_OF_WEEK 4")
        for db in ("cov_hjp_ms", "cov_hjp_us", "cov_hjp_ns"):
            tdSql.execute(f"create table {db}.ta (ts timestamp, v int)")
            tdSql.execute(f"create table {db}.tb (ts timestamp, k int)")
            tdSql.execute(f"create table {db}.tc (ts timestamp, k int)")
            tdSql.execute(
                f"insert into {db}.ta values "
                f"('1970-01-01 00:00:00.000', 6) "
                f"('1970-01-01 00:00:00.400', 7) "
                f"('2024-01-01 12:00:00.000', 1) "
                f"('2024-01-01 12:00:00.400', 2) "
                f"('2024-01-01 12:00:01.000', 3) "
                f"('2024-01-01 12:00:02.000', 4) "
                f"('2024-01-08 12:00:00.000', 5)"
            )
            tdSql.execute(
                f"insert into {db}.tb values "
                f"('1970-01-01 00:00:00.000', 60) "
                f"('1970-01-01 00:00:01.000', 70) "
                f"('2024-01-01 12:00:00.000', 10) "
                f"('2024-01-01 12:00:00.800', 20) "
                f"('2024-01-01 12:00:01.000', 30) "
                f"('2024-01-01 12:00:03.000', 40) "
                f"('2024-01-08 12:00:00.000', 50)"
            )
            tdSql.execute(
                f"insert into {db}.tc values "
                f"('2024-01-01 12:00:00.000', 80) "
                f"('2024-01-03 00:00:00.000', 70)"
            )

        try:
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_us.tb b on a.ts = b.ts order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_us.ta a "
                "inner join cov_hjp_ns.tb b on a.ts = b.ts order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ns.tb b on a.ts = b.ts order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ms.tb b "
                "on a.ts = '2024-01-01 12:00:00.000' "
                "and b.ts = '2024-01-01 12:00:00.000' "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1s) = timetruncate(b.ts, 1s) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ns.tb b "
                "on timetruncate(a.ts, 1s) = timetruncate(b.ts, 1s) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_us.ta a "
                "inner join cov_hjp_ns.tb b "
                "on timetruncate(a.ts, 1s) = timetruncate(b.ts, 1s) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from ("
                "select ta.ts as ts, ta.v as v from cov_hjp_ms.ta ta "
                "full join cov_hjp_ms.tc tc on ta.ts = tc.ts) a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1s) = timetruncate(b.ts, 1s) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from ("
                "select ta.ts as ts, ta.v as v from cov_hjp_ms.ta ta "
                "full join cov_hjp_ms.tc tc on ta.ts = tc.ts) a "
                "inner join cov_hjp_us.tb b on a.ts = b.ts "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from ("
                "select ts, v from cov_hjp_ms.ta) a "
                "inner join cov_hjp_ns.tb b "
                "on timetruncate(a.ts, 1s) = timetruncate(b.ts, 1s) "
                "order by a.v, b.k"
            )

            tdSql.execute("SET FIRST_DAY_OF_WEEK 1")
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1w) = timetruncate(b.ts, 1w) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_us.ta a "
                "inner join cov_hjp_ns.tb b "
                "on timetruncate(a.ts, 1w) = timetruncate(b.ts, 1w) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from ("
                "select ta.ts as ts, ta.v as v from cov_hjp_ms.ta ta "
                "full join cov_hjp_ms.tc tc on ta.ts = tc.ts) a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1w) = timetruncate(b.ts, 1w) "
                "order by a.v, b.k"
            )

            tdSql.execute("SET FIRST_DAY_OF_WEEK 6")
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1w) = timetruncate(b.ts, 1w) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ns.tb b "
                "on timetruncate(a.ts, 1w) = timetruncate(b.ts, 1w) "
                "order by a.v, b.k"
            )

            tdSql.execute("SET TIMEZONE '+08:00'")
            tdSql.execute("SET FIRST_DAY_OF_WEEK 4")
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_us.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from ("
                "select ta.ts as ts, ta.v as v from cov_hjp_ms.ta ta "
                "full join cov_hjp_ms.tc tc on ta.ts = tc.ts) a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )

            tdSql.execute("SET TIMEZONE '-05:00'")
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ns.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )
            tdSql.execute("SET FIRST_DAY_OF_WEEK 6")
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1w) = timetruncate(b.ts, 1w) "
                "order by a.v, b.k"
            )
            tdSql.execute("SET TIMEZONE '-12:00'")
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )

            tdSql.execute("SET TIMEZONE 'Asia/Shanghai'")
            tdSql.execute("SET FIRST_DAY_OF_WEEK 4")
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ns.ta a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from ("
                "select ta.ts as ts, ta.v as v from cov_hjp_ms.ta ta "
                "full join cov_hjp_ms.tc tc on ta.ts = tc.ts) a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )

            tdSql.execute("SET TIMEZONE 'America/New_York'")
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_us.ta a "
                "inner join cov_hjp_ns.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from cov_hjp_ms.ta a "
                "inner join cov_hjp_ms.tb b "
                "on timetruncate(a.ts, 1w) = timetruncate(b.ts, 1w) "
                "order by a.v, b.k"
            )
            tdSql.query(
                "select /*+ hash_join() */ a.v, b.k from ("
                "select ta.ts as ts, ta.v as v from cov_hjp_ms.ta ta "
                "full join cov_hjp_ms.tc tc on ta.ts = tc.ts) a "
                "inner join cov_hjp_us.tb b "
                "on timetruncate(a.ts, 1d) = timetruncate(b.ts, 1d) "
                "order by a.v, b.k"
            )
        finally:
            tdSql.execute("SET TIMEZONE 'UTC'")
            tdSql.execute("SET FIRST_DAY_OF_WEEK 4")

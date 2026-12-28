from new_test_framework.utils import tdSql


class TestMJoinLaunchPrimExpr:
    updatecfgDict = {"clientCfg": {"timezone": "UTC", "firstDayOfWeek": 1}}

    def test_mjoin_launch_prim_expr(self):
        """Launch merge-join primary expressions on scale and truncate keys

        Window-join and asof-join millisecond, microsecond, and nanosecond tables so
        merge join scales timestamps and evaluates named-timezone, fixed-offset, and
        weekly timetruncate, including NULL keys and grouped stable joins.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists cov_mjoin_ms")
        tdSql.execute("drop database if exists cov_mjoin_us")
        tdSql.execute("drop database if exists cov_mjoin_ns")
        tdSql.execute("create database cov_mjoin_ms precision 'ms' keep 36500")
        tdSql.execute("create database cov_mjoin_us precision 'us' keep 36500")
        tdSql.execute("create database cov_mjoin_ns precision 'ns' keep 36500")
        tdSql.execute(
            "create table cov_mjoin_ms.t1 (ts timestamp, t_col timestamp, v int)"
        )
        tdSql.execute(
            "create table cov_mjoin_ms.t2 (ts timestamp, t_col timestamp, v int)"
        )
        tdSql.execute(
            "create table cov_mjoin_us.u1 (ts timestamp, t_col timestamp, v int)"
        )
        tdSql.execute(
            "create table cov_mjoin_us.u2 (ts timestamp, t_col timestamp, v int)"
        )
        tdSql.execute(
            "create table cov_mjoin_ns.n1 (ts timestamp, t_col timestamp, v int)"
        )
        tdSql.execute(
            "create table cov_mjoin_ns.n2 (ts timestamp, t_col timestamp, v int)"
        )
        tdSql.execute(
            "create stable cov_mjoin_ms.stb1 "
            "(ts timestamp, t_col timestamp, v int) tags (gid int)"
        )
        tdSql.execute(
            "create stable cov_mjoin_us.stb2 "
            "(ts timestamp, t_col timestamp, v int) tags (gid int)"
        )
        tdSql.execute("create table cov_mjoin_ms.st1 using cov_mjoin_ms.stb1 tags(1)")
        tdSql.execute("create table cov_mjoin_ms.st2 using cov_mjoin_ms.stb1 tags(2)")
        tdSql.execute("create table cov_mjoin_us.su1 using cov_mjoin_us.stb2 tags(1)")
        tdSql.execute("create table cov_mjoin_us.su2 using cov_mjoin_us.stb2 tags(2)")
        tdSql.execute(
            "insert into cov_mjoin_ms.t1 values "
            "('2024-01-01 12:00:00.000', '2024-01-01 12:00:00.000', 1) "
            "('2024-01-01 13:00:00.000', NULL, 2) "
            "('2024-01-02 12:00:00.000', '2024-01-02 12:00:00.000', 3) "
            "('2024-01-08 12:00:00.000', '2024-01-08 12:00:00.000', 4)"
        )
        tdSql.execute(
            "insert into cov_mjoin_ms.t2 values "
            "('2024-01-01 12:30:00.000', '2024-01-01 12:30:00.000', 11) "
            "('2024-01-02 18:00:00.000', '2024-01-02 18:00:00.000', 12) "
            "('2024-01-09 12:00:00.000', '2024-01-09 12:00:00.000', 13)"
        )
        tdSql.execute(
            "insert into cov_mjoin_us.u1 values "
            "('2024-01-01 12:00:00.000', '2024-01-01 12:00:00.000', 1) "
            "('2024-01-01 13:00:00.000', NULL, 2) "
            "('2024-01-02 12:00:00.000', '2024-01-02 12:00:00.000', 3) "
            "('2024-01-08 12:00:00.000', '2024-01-08 12:00:00.000', 4)"
        )
        tdSql.execute(
            "insert into cov_mjoin_us.u2 values "
            "('2024-01-01 12:30:00.000', '2024-01-01 12:30:00.000', 11) "
            "('2024-01-02 18:00:00.000', '2024-01-02 18:00:00.000', 12) "
            "('2024-01-09 12:00:00.000', '2024-01-09 12:00:00.000', 13)"
        )
        tdSql.execute(
            "insert into cov_mjoin_ns.n1 values "
            "('2024-01-01 12:00:00.000', '2024-01-01 12:00:00.000', 1) "
            "('2024-01-01 13:00:00.000', NULL, 2) "
            "('2024-01-02 12:00:00.000', '2024-01-02 12:00:00.000', 3) "
            "('2024-01-08 12:00:00.000', '2024-01-08 12:00:00.000', 4)"
        )
        tdSql.execute(
            "insert into cov_mjoin_ns.n2 values "
            "('2024-01-01 12:30:00.000', '2024-01-01 12:30:00.000', 11) "
            "('2024-01-02 18:00:00.000', '2024-01-02 18:00:00.000', 12) "
            "('2024-01-09 12:00:00.000', '2024-01-09 12:00:00.000', 13)"
        )
        tdSql.execute(
            "insert into cov_mjoin_ms.st1 values "
            "('2024-01-01 12:00:00.000', '2024-01-01 12:00:00.000', 1) "
            "('2024-01-01 13:00:00.000', NULL, 2)"
        )
        tdSql.execute(
            "insert into cov_mjoin_ms.st2 values "
            "('2024-01-02 12:00:00.000', '2024-01-02 12:00:00.000', 3) "
            "('2024-01-08 12:00:00.000', '2024-01-08 12:00:00.000', 4)"
        )
        tdSql.execute(
            "insert into cov_mjoin_us.su1 values "
            "('2024-01-01 12:00:00.000', '2024-01-01 12:00:00.000', 1) "
            "('2024-01-01 13:00:00.000', NULL, 2)"
        )
        tdSql.execute(
            "insert into cov_mjoin_us.su2 values "
            "('2024-01-02 12:00:00.000', '2024-01-02 12:00:00.000', 3) "
            "('2024-01-08 12:00:00.000', '2024-01-08 12:00:00.000', 4)"
        )

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.t1 a "
            "left window join cov_mjoin_us.u1 b "
            "window_time(a.ts, b.ts) window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 0, 2)
        tdSql.checkData(1, 1, 2)
        tdSql.checkData(2, 0, 3)
        tdSql.checkData(2, 1, 3)
        tdSql.checkData(3, 0, 4)
        tdSql.checkData(3, 1, 4)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.t1 a "
            "left window join cov_mjoin_ns.n1 b "
            "window_time(a.ts, b.ts) window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(3, 1, 4)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_us.u1 a "
            "left window join cov_mjoin_ns.n1 b "
            "window_time(a.ts, b.ts) window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(3, 1, 4)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.t1 a "
            "left window join cov_mjoin_us.u1 b "
            "window_time(a.t_col, b.t_col) window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 0, 3)
        tdSql.checkData(1, 1, 3)
        tdSql.checkData(2, 0, 4)
        tdSql.checkData(2, 1, 4)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.t1 a "
            "left window join cov_mjoin_ms.t2 b "
            "window_time(timetruncate(a.ts, 1d, 'America/New_York'), "
            "timetruncate(b.ts, 1d, 'America/New_York')) "
            "window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(1, 0, 2)
        tdSql.checkData(1, 1, 11)
        tdSql.checkData(2, 0, 3)
        tdSql.checkData(2, 1, 12)
        tdSql.checkData(3, 0, 4)
        tdSql.checkData(3, 1, None)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.t1 a "
            "left window join cov_mjoin_ms.t2 b "
            "window_time(timetruncate(a.ts, 1d, '+0800'), "
            "timetruncate(b.ts, 1d, '+0800')) "
            "window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(1, 1, 11)
        tdSql.checkData(2, 1, 12)
        tdSql.checkData(3, 1, None)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.t1 a "
            "left window join cov_mjoin_ms.t2 b "
            "window_time(timetruncate(a.ts, 1w), timetruncate(b.ts, 1w)) "
            "window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(7)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(1, 0, 1)
        tdSql.checkData(1, 1, 12)
        tdSql.checkData(6, 0, 4)
        tdSql.checkData(6, 1, 13)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_us.u1 a "
            "left window join cov_mjoin_us.u2 b "
            "window_time(timetruncate(a.ts, 1d, 'UTC'), "
            "timetruncate(b.ts, 1d, 'UTC')) "
            "window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(2, 1, 12)
        tdSql.checkData(3, 1, None)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.t1 a "
            "left window join cov_mjoin_us.u2 b "
            "window_time(timetruncate(a.ts, 1d, 'UTC'), "
            "timetruncate(b.ts, 1d, 'UTC')) "
            "window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(2, 1, 12)
        tdSql.checkData(3, 1, None)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.t1 a "
            "left window join cov_mjoin_ns.n2 b "
            "window_time(timetruncate(a.ts, 1d, 'America/New_York'), "
            "timetruncate(b.ts, 1d, 'America/New_York')) "
            "window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(2, 1, 12)
        tdSql.checkData(3, 1, None)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_us.u1 a "
            "left window join cov_mjoin_ns.n2 b "
            "window_time(timetruncate(a.ts, 1d, '+0800'), "
            "timetruncate(b.ts, 1d, '+0800')) "
            "window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(2, 1, 12)
        tdSql.checkData(3, 1, None)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.t1 a "
            "left window join cov_mjoin_us.u2 b "
            "window_time(timetruncate(a.ts, 1w), timetruncate(b.ts, 1w)) "
            "window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(7)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(6, 0, 4)
        tdSql.checkData(6, 1, 13)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.t1 a "
            "left window join cov_mjoin_ms.t2 b "
            "window_time(timetruncate(a.t_col, 1d, 'UTC'), "
            "timetruncate(b.t_col, 1d, 'UTC')) "
            "window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(1, 0, 3)
        tdSql.checkData(1, 1, 12)
        tdSql.checkData(2, 0, 4)
        tdSql.checkData(2, 1, None)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.stb1 a "
            "left window join cov_mjoin_us.stb2 b on a.gid = b.gid "
            "window_time(timetruncate(a.ts, 1d, 'America/New_York'), "
            "timetruncate(b.ts, 1d, 'America/New_York')) "
            "window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(6)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 0, 1)
        tdSql.checkData(1, 1, 2)
        tdSql.checkData(4, 0, 3)
        tdSql.checkData(4, 1, 3)
        tdSql.checkData(5, 0, 4)
        tdSql.checkData(5, 1, 4)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.stb1 a "
            "left window join cov_mjoin_us.stb2 b on a.gid = b.gid "
            "window_time(a.ts, b.ts) window_offset(0s, 0s) order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(3, 0, 4)
        tdSql.checkData(3, 1, 4)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.t1 a "
            "left asof join cov_mjoin_us.u2 b on a.ts >= b.ts order by a.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(1, 1, 11)
        tdSql.checkData(2, 1, 11)
        tdSql.checkData(3, 1, 12)

        tdSql.query(
            "select a.v, b.v from cov_mjoin_ms.t1 a "
            "left asof join cov_mjoin_ns.n2 b on a.ts >= b.ts order by a.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(1, 1, 11)
        tdSql.checkData(2, 1, 11)
        tdSql.checkData(3, 1, 12)

        tdSql.query(
            "select /*+ MERGE_JOIN() */ a.v, b.v from cov_mjoin_ms.t1 a "
            "join cov_mjoin_us.u1 b on a.ts = b.ts order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(3, 0, 4)
        tdSql.checkData(3, 1, 4)

        tdSql.query(
            "select /*+ MERGE_JOIN() */ a.v, b.v from cov_mjoin_ms.t1 a "
            "join cov_mjoin_ns.n1 b on a.ts = b.ts order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(3, 1, 4)

        tdSql.query(
            "select /*+ MERGE_JOIN() */ a.v, b.v from cov_mjoin_ms.t1 a "
            "join cov_mjoin_us.u1 b on a.t_col = b.t_col order by a.v, b.v"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 3)
        tdSql.checkData(2, 0, 4)

        tdSql.query(
            "select /*+ MERGE_JOIN() */ a.v, b.v from cov_mjoin_ms.stb1 a "
            "join cov_mjoin_us.stb2 b on a.ts = b.ts and a.gid = b.gid "
            "order by a.v, b.v"
        )
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(3, 0, 4)

        tdSql.query(
            "select /*+ MERGE_JOIN() */ a.v, b.v from cov_mjoin_ms.t1 a "
            "join cov_mjoin_ms.t2 b on "
            "timetruncate(a.ts, 1d, 'America/New_York') = "
            "timetruncate(b.ts, 1d, 'America/New_York') "
            "order by a.v, b.v"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(1, 0, 2)
        tdSql.checkData(1, 1, 11)
        tdSql.checkData(2, 0, 3)
        tdSql.checkData(2, 1, 12)

        tdSql.query(
            "select /*+ MERGE_JOIN() */ a.v, b.v from cov_mjoin_ms.t1 a "
            "join cov_mjoin_us.u2 b on "
            "timetruncate(a.ts, 1d, '+0800') = "
            "timetruncate(b.ts, 1d, '+0800') "
            "order by a.v, b.v"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(2, 1, 12)

        tdSql.query(
            "select /*+ MERGE_JOIN() */ a.v, b.v from cov_mjoin_ms.t1 a "
            "join cov_mjoin_ms.t2 b on "
            "timetruncate(a.ts, 1w) = timetruncate(b.ts, 1w) "
            "order by a.v, b.v"
        )
        tdSql.checkRows(7)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(1, 0, 1)
        tdSql.checkData(1, 1, 12)
        tdSql.checkData(6, 0, 4)
        tdSql.checkData(6, 1, 13)

        tdSql.execute("drop database cov_mjoin_ms")
        tdSql.execute("drop database cov_mjoin_us")
        tdSql.execute("drop database cov_mjoin_ns")

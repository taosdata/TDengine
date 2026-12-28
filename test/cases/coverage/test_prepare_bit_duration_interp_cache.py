from new_test_framework.utils import tdSql


class TestPrepareBitDurationInterpCache:
    def test_prepare_bit_duration_interp_cache(self):
        """Cover bit_duration interp cache prepare on interval and reverse scans.

        Drive hash and merge interval aggregation so each input block is prepared,
        including composite primary-key tables, duplicate timestamps, NULL values,
        split blocks, empty or fully filtered inputs, and reverse predecessor scans.
        Also cover external windows whose start needs a predecessor row.

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists cov_bit_dur_prep")
        tdSql.execute(
            "create database cov_bit_dur_prep vgroups 2 precision 'ms'"
        )
        tdSql.execute("use cov_bit_dur_prep")

        tdSql.execute("create table t_plain (ts timestamp, v int)")
        tdSql.execute(
            "insert into t_plain values "
            "('2024-01-01 00:00:00.000',1)"
            "('2024-01-01 00:00:01.000',1)"
            "('2024-01-01 00:00:03.000',0)"
            "('2024-01-01 00:00:05.000',0)"
        )
        tdSql.query(
            "select _wstart, bit_duration(v,1,0), bit_duration(v,1,1) "
            "from t_plain interval(2s) order by _wstart"
        )
        tdSql.checkRows(3)
        tdSql.query(
            "select _wstart, bit_duration(v,1,0) from t_plain "
            "interval(2s) sliding(1s) order by _wstart"
        )
        tdSql.query(
            "select _wstart, bit_duration(v) from t_plain "
            "interval(2s) order by _wstart"
        )
        tdSql.query(
            "select _wstart, bit_duration(v,1,2) from t_plain "
            "interval(2s) order by _wstart"
        )
        tdSql.query(
            "select _wstart, bit_duration(v,1,0) from t_plain "
            "interval(2s) order by _wstart desc"
        )

        tdSql.execute("create table t_bool (ts timestamp, v bool)")
        tdSql.execute(
            "insert into t_bool values "
            "('2024-01-01 00:00:00.000',true)"
            "('2024-01-01 00:00:01.000',true)"
            "('2024-01-01 00:00:03.000',false)"
        )
        tdSql.query(
            "select _wstart, bit_duration(v,1,0) from t_bool "
            "interval(2s) order by _wstart"
        )
        tdSql.checkRows(2)

        tdSql.execute(
            "create table t_types (ts timestamp, ti tinyint, bi bigint, v int)"
        )
        tdSql.execute(
            "insert into t_types values "
            "('2024-01-01 00:00:00.000',1,1,1)"
            "('2024-01-01 00:00:01.000',1,1,1)"
            "('2024-01-01 00:00:03.000',0,0,0)"
        )
        tdSql.query(
            "select _wstart, bit_duration(ti,1,0), bit_duration(bi,1,0) "
            "from t_types interval(2s) order by _wstart"
        )
        tdSql.checkRows(2)

        tdSql.execute("create table t_split (ts timestamp, v int)")
        tdSql.execute(
            "insert into t_split values ('2024-01-01 00:00:00.000',1)"
        )
        tdSql.execute("flush database cov_bit_dur_prep")
        tdSql.execute(
            "insert into t_split values "
            "('2024-01-01 00:00:01.000',1)"
            "('2024-01-01 00:00:02.000',1)"
            "('2024-01-01 00:00:03.000',1)"
            "('2024-01-01 00:00:04.000',1)"
            "('2024-01-01 00:00:05.000',1)"
        )
        tdSql.query(
            "select _wstart, bit_duration(v,1,0) from t_split "
            "interval(2s) order by _wstart"
        )
        tdSql.checkRows(3)

        tdSql.execute(
            "create table t_pk (ts timestamp, pk int primary key, v int)"
        )
        tdSql.execute(
            "insert into t_pk values "
            "('2024-01-01 00:00:00.000',1,1)"
            "('2024-01-01 00:00:00.000',2,0)"
            "('2024-01-01 00:00:03.000',1,0)"
            "('2024-01-01 00:00:04.000',1,0)"
        )
        tdSql.query(
            "select _wstart, bit_duration(v,1,0) from t_pk "
            "interval(2s) order by _wstart"
        )
        tdSql.checkRows(3)

        tdSql.execute(
            "create table t_pk_dup (ts timestamp, pk int primary key, v int)"
        )
        tdSql.execute(
            "insert into t_pk_dup values "
            "('2024-01-01 00:00:00.800',1,0)"
        )
        tdSql.execute("flush database cov_bit_dur_prep")
        tdSql.execute(
            "insert into t_pk_dup values "
            "('2024-01-01 00:00:00.900',1,1)"
            "('2024-01-01 00:00:00.900',2,1)"
            "('2024-01-01 00:00:00.900',3,1)"
        )
        tdSql.execute("flush database cov_bit_dur_prep")
        tdSql.execute(
            "insert into t_pk_dup values "
            "('2024-01-01 00:00:01.500',1,0)"
            "('2024-01-01 00:00:01.500',2,0)"
            "('2024-01-01 00:00:02.500',1,1)"
        )
        tdSql.query(
            "select _wstart, bit_duration(v,1,0) from t_pk_dup "
            "interval(1s) order by _wstart"
        )
        tdSql.query(
            "select _wstart, bit_duration(v,1,0) from t_pk_dup "
            "interval(1s) order by _wstart desc"
        )

        tdSql.execute(
            "create table t_pk_null (ts timestamp, pk int primary key, v int)"
        )
        tdSql.execute(
            "insert into t_pk_null values "
            "('2024-01-01 00:00:00.000',1,1)"
            "('2024-01-01 00:00:01.000',1,NULL)"
            "('2024-01-01 00:00:02.000',1,NULL)"
            "('2024-01-01 00:00:03.000',1,0)"
            "('2024-01-01 00:00:04.000',1,0)"
        )
        tdSql.query(
            "select _wstart, bit_duration(v,1,0) from t_pk_null "
            "interval(2s) order by _wstart"
        )
        tdSql.checkRows(3)

        tdSql.execute(
            "create table t_null_boundary (ts timestamp, v int)"
        )
        tdSql.execute(
            "insert into t_null_boundary values "
            "('2024-01-01 00:00:00.000',1)"
            "('2024-01-01 00:00:01.000',NULL)"
            "('2024-01-01 00:00:03.000',0)"
            "('2024-01-01 00:00:04.000',0)"
        )
        tdSql.query(
            "select _wstart, bit_duration(v,1,0) from t_null_boundary "
            "interval(2s) order by _wstart"
        )
        tdSql.checkRows(3)

        tdSql.execute(
            "create table stb (ts timestamp, v int) tags (gid int)"
        )
        tdSql.execute("create table ct1 using stb tags (1)")
        tdSql.execute("create table ct2 using stb tags (2)")
        tdSql.execute(
            "insert into ct1 values "
            "('2024-01-01 00:00:00.000',1)"
            "('2024-01-01 00:00:02.000',0)"
        )
        tdSql.execute(
            "insert into ct2 values "
            "('2024-01-01 00:00:01.000',1)"
            "('2024-01-01 00:00:03.000',0)"
        )
        tdSql.query(
            "select tbname, _wstart, bit_duration(v,1,0) from stb "
            "partition by tbname interval(2s) order by tbname, _wstart"
        )
        tdSql.query(
            "select _wstart, bit_duration(v,1,0) from stb "
            "interval(2s) order by _wstart"
        )

        tdSql.execute(
            "create table t_win (ts timestamp, end_ts timestamp)"
        )
        tdSql.execute(
            "insert into t_win values "
            "('2024-01-01 00:00:01.000','2024-01-01 00:00:02.000')"
            "('2024-01-01 00:00:02.000','2024-01-01 00:00:03.000')"
        )

        tdSql.execute("create table t_ext (ts timestamp, v int)")
        tdSql.execute(
            "insert into t_ext values "
            "('2024-01-01 00:00:00.800',0)"
            "('2024-01-01 00:00:00.900',1)"
            "('2024-01-01 00:00:01.500',0)"
            "('2024-01-01 00:00:02.500',1)"
        )
        tdSql.query(
            "select bit_duration(v,1,0), count(*) from t_ext "
            "external_window((select ts,end_ts from t_win order by ts) w)"
        )
        tdSql.checkRows(2)
        tdSql.query(
            "select bit_duration(v,1,0), count(*) from t_ext "
            "where ts >= '2024-01-01 00:00:00.950' "
            "external_window((select ts,end_ts from t_win order by ts) w)"
        )
        tdSql.query(
            "select bit_duration(v,1,0), count(*) from t_ext "
            "where v > 100 "
            "external_window((select ts,end_ts from t_win order by ts) w)"
        )

        tdSql.query(
            "select bit_duration(v,1,0), count(*) from t_pk_dup "
            "external_window((select ts,end_ts from t_win order by ts) w)"
        )
        tdSql.checkRows(2)

        tdSql.execute(
            "create table t_pk_prev_null "
            "(ts timestamp, pk int primary key, v int)"
        )
        tdSql.execute(
            "insert into t_pk_prev_null values "
            "('2024-01-01 00:00:00.700',1,1)"
        )
        tdSql.execute("flush database cov_bit_dur_prep")
        tdSql.execute(
            "insert into t_pk_prev_null values "
            "('2024-01-01 00:00:00.900',1,NULL)"
            "('2024-01-01 00:00:00.900',2,NULL)"
        )
        tdSql.execute("flush database cov_bit_dur_prep")
        tdSql.execute(
            "insert into t_pk_prev_null values "
            "('2024-01-01 00:00:01.500',1,0)"
            "('2024-01-01 00:00:02.500',1,1)"
        )
        tdSql.query(
            "select bit_duration(v,1,0), count(*) from t_pk_prev_null "
            "external_window((select ts,end_ts from t_win order by ts) w)"
        )
        tdSql.checkRows(2)

        tdSql.execute(
            "create table t_pk_prev_multi "
            "(ts timestamp, pk int primary key, v int)"
        )
        tdSql.execute(
            "insert into t_pk_prev_multi values "
            "('2024-01-01 00:00:00.600',1,0)"
            "('2024-01-01 00:00:00.600',2,1)"
        )
        tdSql.execute("flush database cov_bit_dur_prep")
        tdSql.execute(
            "insert into t_pk_prev_multi values "
            "('2024-01-01 00:00:00.850',1,1)"
            "('2024-01-01 00:00:00.850',2,0)"
            "('2024-01-01 00:00:00.950',1,NULL)"
            "('2024-01-01 00:00:00.950',2,NULL)"
        )
        tdSql.execute("flush database cov_bit_dur_prep")
        tdSql.execute(
            "insert into t_pk_prev_multi values "
            "('2024-01-01 00:00:01.200',1,0)"
            "('2024-01-01 00:00:01.200',2,0)"
            "('2024-01-01 00:00:02.200',1,1)"
            "('2024-01-01 00:00:02.800',1,1)"
        )
        tdSql.query(
            "select bit_duration(v,1,0), bit_duration(v,1,1), count(*) "
            "from t_pk_prev_multi "
            "external_window((select ts,end_ts from t_win order by ts) w)"
        )
        tdSql.checkRows(2)

        tdSql.query(
            "select bit_duration(v,1,0), count(*) from stb "
            "partition by tbname "
            "external_window((select ts,end_ts from t_win order by ts) w)"
        )

        tdSql.query(
            "select _wstart, bit_duration(v,1,0) from t_plain "
            "where v > 100 interval(2s)"
        )
        tdSql.execute(
            "create table t_empty (ts timestamp, pk int primary key, v int)"
        )
        tdSql.query(
            "select bit_duration(v,1,0), count(*) from t_empty "
            "external_window((select ts,end_ts from t_win order by ts) w)"
        )
        tdSql.query(
            "select _wstart, bit_duration(v,1,0) from t_empty interval(2s)"
        )
        tdSql.query(
            "select bit_duration(v,1,0), count(*) from t_empty "
            "where v > 0 "
            "external_window((select ts,end_ts from t_win order by ts) w)"
        )

        tdSql.execute("drop database if exists cov_bit_dur_prep")

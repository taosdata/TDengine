from new_test_framework.utils import tdSql

class TestCreateHintNodeList:
    def test_create_hint_node_list(self):
        """Query with optimizer hints that build node lists

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists hint_db")
        tdSql.execute("create database hint_db")
        tdSql.execute("use hint_db")
        tdSql.execute("create table t (ts timestamp, v int)")
        tdSql.execute("insert into t values ('2024-01-01 00:00:00.000', 1)")

        tdSql.query("select /*+ smalldata_ts_sort() */ * from t")
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, 1)

        tdSql.query("select /*+ win_optimize_batch() */ * from t")
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, 1)

        tdSql.query("select /*+ win_optimize_single() */ * from t")
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, 1)

        tdSql.query("select /*+ batch_scan batch_scan */ * from t")
        tdSql.query("select /*+ no_batch_scan no_batch_scan */ * from t")
        tdSql.query("select /*+ sort_for_group sort_for_group */ * from t")
        tdSql.query("select /*+ partition_first partition_first */ * from t")
        tdSql.query("select /*+ para_tables_sort para_tables_sort */ * from t")
        tdSql.query("select /*+ smalldata_ts_sort smalldata_ts_sort */ * from t")
        tdSql.query("select /*+ smalldata_scan_sort smalldata_scan_sort */ * from t")
        tdSql.query("select /*+ skip_tsma skip_tsma */ * from t")
        tdSql.query("select /*+ win_optimize_batch win_optimize_batch */ * from t")
        tdSql.query("select /*+ win_optimize_single win_optimize_single */ * from t")
        tdSql.query("select /*+ batch_scan(,) */ * from t")
        tdSql.query("select /*+ () */ * from t")
        tdSql.query("select /*+ batch_scan(() */ * from t")

from new_test_framework.utils import tdSql
import taos

class TestTransferTbListEmptyBt:
    def test_empty_backtick_list(self):
        """Reject an empty backtick table list

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        tdSql.execute("drop database if exists db_bt1")
        tdSql.execute("create database db_bt1")
        conn = taos.connect(database="db_bt1")
        failed = False
        try:
            conn.load_table_info("`")
        except Exception as e:
            failed = True
            msg = str(e).lower()
            assert "invalid" in msg or "operation" in msg
        finally:
            conn.close()
        assert failed
        tdSql.execute("drop database if exists db_bt1")

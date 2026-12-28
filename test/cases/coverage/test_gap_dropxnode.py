from new_test_framework.utils import tdSql

class TestDropXnodeResource:
    def test_drop_xnode_resource(self):
        """Reject invalid drop xnode resource names

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        long_name = "n" * 300
        tdSql.error("drop xnode task ''")
        tdSql.error("drop xnode job " + long_name)
        tdSql.error("drop xnode task '" + long_name + "'")
        tdSql.error("drop xnode task task_id_name")
        tdSql.error("drop xnode task 11")
        tdSql.error("drop xnode task 1.5")
        tdSql.error("drop xnode agent '" + long_name + "'")
        tdSql.error("drop xnode agent agent_id_name")
        tdSql.error("drop xnode agent 22")
        tdSql.error("drop xnode agent 2.5")
        tdSql.error("drop xnode job '33'")
        tdSql.error("drop xnode job 33")
        tdSql.error("drop xnode job 3.5")
        tdSql.query("select 1")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)

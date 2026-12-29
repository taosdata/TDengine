# Copyright (c) 2023 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

from new_test_framework.utils import tdLog, tdSql, tdDnodes
import sys 
from math import inf

class TestQueryPseudoColumn:
    def caseDescription(self):
        '''
        case1<shenglian zhou>: [TS-3904/TS-3005] pseudo column test case
        ''' 
        return
    
    def setup_class(cls):
        tdLog.debug("start to execute %s" % __file__)
        cls._conn = cls.conn
        
    def restartTaosd(self, index=1, dbname="db"):
        tdDnodes.stop(index)
        tdDnodes.startWithoutSleep(index)
        tdSql.execute(f"use pseudo_col")

    def test_query_pseudo_column(self):
        """Pseudo column basic
        
        1. Create 1 database 1 stable 2 child tables
        2. Insert 1 rows for each child table
        3. select tbname from stable and check the result
        4. order by tbname and check the result
        5. select tbname with backquote and check the result
        6. select tbname with table prefix and check the result
        7. select _wstart, _wend, _wduration with interval clause and check the result
        8. select _wstart, _wend, _wduration without interval clause and expect error
        9. select _irowts with range clause and check the result
        10. select _irowts without range clause and expect error
        11. select _wstart, _wend, _wduration with nested query and check the result
        

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-11-06 Alex Duan Migrated from  uncatalog/develop-test/2-query/test_pseudo_column.py

        """
        print("running {}".format(__file__))
        tdSql.execute("drop database if exists pseudo_col")
        tdSql.execute("create database if not exists pseudo_col")
        tdSql.execute('use pseudo_col')
        tdSql.execute('create table st(ts timestamp, f int) tags (t int)')
        tdSql.execute("insert into ct1 using st tags(1) values('2023-10-10 14:10:00', 1)('2023-10-10 14:10:01', 11)")
        tdSql.execute("insert into ct2 using st tags(2) values('2023-10-10 14:10:02', 2)('2023-10-10 14:10:03', 22)")

        tdSql.query('select tbname from (select tbname from st) order by tbname')
        tdSql.checkCols(1)
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, 'ct1')
        tdSql.checkData(1, 0, 'ct1')
        tdSql.checkData(2, 0, 'ct2')
        tdSql.checkData(2, 0, 'ct2')

        tdSql.query('select `tbname` from (select tbname from st) order by tbname')
        tdSql.checkCols(1)
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, 'ct1')
        tdSql.checkData(1, 0, 'ct1')
        tdSql.checkData(2, 0, 'ct2')
        tdSql.checkData(2, 0, 'ct2')

        tdSql.query('select `tbname` from (select tbname from st) order by tbname')
        tdSql.checkCols(1)
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, 'ct1')
        tdSql.checkData(1, 0, 'ct1')
        tdSql.checkData(2, 0, 'ct2')
        tdSql.checkData(2, 0, 'ct2')

        tdSql.query('select tbname from (select st.tbname from st) order by tbname')
        tdSql.checkCols(1)
        tdSql.checkRows(4)
        tdSql.checkData(0, 0, 'ct1')
        tdSql.checkData(1, 0, 'ct1')
        tdSql.checkData(2, 0, 'ct2')
        tdSql.checkData(2, 0, 'ct2')
        
        tdSql.query('select * from (select tbname, avg(f) from st partition by tbname) a partition by a.tbname order by a.tbname');       
        tdSql.checkRows(2)
        tdSql.checkCols(2)
        tdSql.checkData(0, 0, 'ct1')
        tdSql.checkData(0, 1, 6.0)
        tdSql.checkData(1, 0, 'ct2')
        tdSql.checkData(1, 1, 12.0)
                         
        tdSql.error('select tbname from (select * from st)')
        tdSql.error('select st.tbname from (select st.tbname from st)')
        tdSql.error('select `st.tbname` from (select st.tbname from st) order by tbname')
        
        tdSql.query('select _wstart, _wend, _wduration, c from (select _wstart, _wend, _wduration, count(*) as c from st interval(1s)) order by _wstart')
        tdSql.checkCols(4)
        tdSql.checkRows(4)
        tdSql.checkData(0, 1, '2023-10-10 14:10:01')
        tdSql.checkData(0, 3, 1)
        
        tdSql.error('select _wstart, _wend, _wduration, c from (select count(*) as c from st) order by _wstart')
        
        tdSql.query("select _irowts, if2 from (select _irowts, interp(f) as if2 from st range('2023-10-10 14:10:00', '2023-10-10 14:10:10') every(1s) fill(value, 8))")
        tdSql.checkRows(11)
        tdSql.checkData(9, 1, 8);
        tdSql.execute('drop database pseudo_col')
        
        tdSql.error("select _irowts, if2 from (select interp(f) as if2 from st range('2023-10-10 14:10:00', '2023-10-10 14:10:10') every(1s) fill(value, 8))")



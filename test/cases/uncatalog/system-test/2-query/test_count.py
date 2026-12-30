# Copyright (c) 2022 TAOS Data, Inc. <jhtao@taosdata.com>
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

from new_test_framework.utils import tdLog, tdSql
from new_test_framework.utils.sqlset import TDSetSql

import os
import platform

class TestCount:
    def setup_class(cls):
        cls.replicaVar = 1  # 设置默认副本数
        tdLog.debug(f"start to excute {__file__}")
        #tdSql.init(conn.cursor(), logSql)
        cls.setsql = TDSetSql()
        cls.rowNum = 10
        cls.ts = 1537146000000
        dbname = "db"
        cls.ntbname = f'{dbname}.ntb'
        cls.stbname = f'{dbname}.stb'
        cls.column_dict = {
            'ts':'timestamp',
            'c1':'int',
            'c2':'float',
            'c3':'double',
            'c4':'timestamp'
        }
        cls.tag_dict = {
            't0':'int'
        }
        cls.tbnum = 2
        cls.tag_values = [
            f'10',
            f'100'
        ]

    def query_stb(self,k,stbname,tbnum,rownum):
        tdSql.query(f'select count({k}) from {stbname}')
        tdSql.checkEqual(tdSql.queryResult[0][0],tbnum*rownum)
        tdSql.query(f'select count({k}) from {stbname} where ts <={self.ts+self.rowNum-1}')
        tdSql.checkEqual(tdSql.queryResult[0][0],tbnum*rownum)
        tdSql.query(f'select count({k}) from {stbname} where ts <={self.ts+self.rowNum-2}')
        tdSql.checkEqual(tdSql.queryResult[0][0],tbnum*(rownum-1))
    def query_ctb(self,k,i,stbname,rownum):
        tdSql.query(f'select count({k}) from {stbname}_{i}')
        tdSql.checkEqual(tdSql.queryResult[0][0],rownum)
        tdSql.query(f'select count({k}) from {stbname}_{i} where ts <={self.ts+self.rowNum-1}')
        tdSql.checkEqual(tdSql.queryResult[0][0],rownum)
        tdSql.query(f'select count({k}) from {stbname}_{i} where ts <={self.ts+self.rowNum-2}')
        tdSql.checkEqual(tdSql.queryResult[0][0],rownum-1)
    def query_ntb(self,k,ntbname,rownum):
        tdSql.query(f'select count({k}) from {ntbname}')
        tdSql.checkEqual(tdSql.queryResult[0][0],rownum)
        tdSql.query(f'select count({k}) from {ntbname} where ts <={self.ts+self.rowNum-1}')
        tdSql.checkEqual(tdSql.queryResult[0][0],rownum)
        tdSql.query(f'select count({k}) from {ntbname} where ts <={self.ts+self.rowNum-2}')
        tdSql.checkEqual(tdSql.queryResult[0][0],rownum-1)
    def query_empty_stb(self):
        tdSql.query(f'select count(*) from (select distinct tbname from {self.stbname})')
        tdSql.checkEqual(tdSql.queryResult[0][0],self.tbnum)
        tdSql.query(f'select count(*) from {self.stbname}')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)
        rows = [2, 0]
        function_names = ['count', 'hyperloglog']
        for i in range(2):
            function_name = function_names[i]
            row = rows[i]
            tdSql.query(f'select {function_name}(tbname) from {self.stbname}')
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 0)
            tdSql.query(f'select {function_name}(c1) from {self.stbname}')
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 0)
            tdSql.query(f'select {function_name}(ts) from {self.stbname}')
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 0)
            tdSql.query(f'select {function_name}(1) from {self.stbname}')
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 0)
            tdSql.query(f'select {function_name}(c1),sum(c2),max(1) from {self.stbname}')
            tdSql.checkRows(1)
            tdSql.checkCols(3)
            tdSql.checkData(0, 0, 0)
            tdSql.checkData(0, 1, None)
            tdSql.checkData(0, 2, None)
            tdSql.query(f'select sum(1),{function_name}(1),max(c2) from {self.stbname}')
            tdSql.checkRows(1)
            tdSql.checkCols(3)
            tdSql.checkData(0, 0, None)
            tdSql.checkData(0, 1, 0)
            tdSql.checkData(0, 2, None)
            tdSql.query(f'select {function_name}(1),sum(1),max(c2),min(1),min(2),min(3),min(4),min(5),min(6),min(7),min(8) from {self.stbname}')
            tdSql.checkRows(1)
            tdSql.checkCols(11)
            tdSql.checkData(0, 0, 0)
            tdSql.checkData(0, 1, None)
            tdSql.checkData(0, 2, None)
            tdSql.checkData(0, 10, None)
            tdSql.query(f'select sum(1),max(c2),min(1),leastsquares(c1,1,1) from {self.stbname}')
            tdSql.checkRows(0)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.stbname} group by tbname')
            tdSql.checkRows(row)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.stbname} group by c1')
            tdSql.checkRows(0)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.stbname} group by t0')
            tdSql.checkRows(row)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.stbname} partition by tbname')
            tdSql.checkRows(row)
            tdSql.query(f'select t0, {function_name}(c1),sum(c1) from {self.stbname} partition by tbname')
            tdSql.checkRows(row)
            tdSql.query(f'select cast(t0 as binary(12)), {function_name}(c1),sum(c1) from {self.stbname} partition by tbname')
            tdSql.checkRows(row)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.stbname} partition by c1')
            tdSql.checkRows(0)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.stbname} partition by t0')
            tdSql.checkRows(row)
            tdSql.query(f'select {function_name}(1) from (select {function_name}(c1),sum(c1) from {self.stbname} group by c1)')
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 0)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.stbname} interval(1s)')
            tdSql.checkRows(0)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.stbname} partition by tbname interval(1s)')
            tdSql.checkRows(0)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.stbname} partition by c1 interval(1s)')
            tdSql.checkRows(0)
            tdSql.query(f'select {function_name}(1),sum(1) from (select {function_name}(1) from {self.stbname} group by tbname order by tbname)')
            tdSql.checkRows(1)
            if 'count' == function_name:
              tdSql.checkData(0, 0, 2)
              tdSql.checkData(0, 1, 2)
            elif 'hyperloglog' == function_name:
              tdSql.checkData(0, 0, 0)
              tdSql.checkData(0, 1, None)

    def query_empty_ntb(self):
        tdSql.query(f'select count(*) from {self.ntbname}')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)
        rows = [1, 0]
        function_names = ['count', 'hyperloglog']
        for i in range(2):
            function_name = function_names[i]
            row = rows[i]
            tdSql.query(f'select {function_name}(tbname) from {self.ntbname}')
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 0)
            tdSql.query(f'select {function_name}(c1) from {self.ntbname}')
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 0)
            tdSql.query(f'select {function_name}(ts) from {self.ntbname}')
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 0)
            tdSql.query(f'select {function_name}(1) from {self.ntbname}')
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 0)
            tdSql.query(f'select {function_name}(c1),sum(c2),max(1) from {self.ntbname}')
            tdSql.checkRows(1)
            tdSql.checkCols(3)
            tdSql.checkData(0, 0, 0)
            tdSql.checkData(0, 1, None)
            tdSql.checkData(0, 2, None)
            tdSql.query(f'select sum(1),{function_name}(1),max(c2) from {self.ntbname}')
            tdSql.checkRows(1)
            tdSql.checkCols(3)
            tdSql.checkData(0, 0, None)
            tdSql.checkData(0, 1, 0)
            tdSql.checkData(0, 2, None)
            tdSql.query(f'select {function_name}(1),sum(1),max(c2),min(1),min(2),min(3),min(4),min(5),min(6),min(7),min(8) from {self.ntbname}')
            tdSql.checkRows(1)
            tdSql.checkCols(11)
            tdSql.checkData(0, 0, 0)
            tdSql.checkData(0, 1, None)
            tdSql.checkData(0, 2, None)
            tdSql.checkData(0, 10, None)
            tdSql.query(f'select sum(1),max(c2),min(1),leastsquares(c1,1,1) from {self.ntbname}')
            tdSql.checkRows(0)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.ntbname} group by tbname')
            tdSql.checkRows(row)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.ntbname} group by c1')
            tdSql.checkRows(0)
            tdSql.query(f'select {function_name}(1) from (select {function_name}(c1),sum(c1) from {self.ntbname} group by c1)')
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 0)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.ntbname} interval(1s)')
            tdSql.checkRows(0)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.ntbname} partition by tbname interval(1s)')
            tdSql.checkRows(0)
            tdSql.query(f'select {function_name}(c1),sum(c1) from {self.ntbname} partition by c1 interval(1s)')
            tdSql.checkRows(0)
            tdSql.query(f'select count(1),sum(1) from (select count(1) from {self.ntbname} group by tbname order by tbname)')
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 1)
            tdSql.checkData(0, 1, 1)

    def count_query_stb(self,column_dict,tag_dict,stbname,tbnum,rownum):
        tdSql.query(f'select count(tbname) from {stbname}')
        tdSql.checkEqual(tdSql.queryResult[0][0],tbnum*rownum)
        tdSql.query(f'SELECT count(*) from (select distinct tbname from {stbname})')
        tdSql.checkEqual(tdSql.queryResult[0][0],tbnum)
        for k in column_dict.keys():
            self.query_stb(k,stbname,tbnum,rownum)
        for k in tag_dict.keys():
            self.query_stb(k,stbname,tbnum,rownum)
    def count_query_ctb(self,column_dict,tag_dict,stbname,tbnum,rownum):
        for i in range(tbnum):
            tdSql.query(f'select count(tbname) from {stbname}_{i}')
            tdSql.checkEqual(tdSql.queryResult[0][0],rownum)
            for k in column_dict.keys():
                self.query_ctb(k,i,stbname,rownum)
            for k in tag_dict.keys():
                self.query_ctb(k,i,stbname,rownum)
    def count_query_ntb(self,column_dict,ntbname,rownum):
        tdSql.query(f'select count(tbname) from {ntbname}')
        tdSql.checkEqual(tdSql.queryResult[0][0],rownum)
        for k in column_dict.keys():
            self.query_ntb(k,ntbname,rownum)
    def insert_data(self,column_dict,tbname,row_num):
        insert_sql = self.setsql.set_insertsql(column_dict,tbname)
        for i in range(row_num):
            insert_list = []
            self.setsql.insert_values(column_dict,i,insert_sql,insert_list,self.ts)
    def check_ntb(self):
        tdSql.prepare()
        tdSql.execute(self.setsql.set_create_normaltable_sql(self.ntbname,self.column_dict))
        self.query_empty_ntb()
        tdSql.execute('flush database db')
        tdSql.query(f'select count(tbname) from {self.ntbname}')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)
        self.insert_data(self.column_dict,self.ntbname,self.rowNum)
        self.count_query_ntb(self.column_dict,self.ntbname,self.rowNum)
        tdSql.execute('flush database db')
        self.count_query_ntb(self.column_dict,self.ntbname,self.rowNum)
        tdSql.execute('drop database db')
    def check_stb(self):
        tdSql.prepare()
        tdSql.execute(self.setsql.set_create_stable_sql(self.stbname,self.column_dict,self.tag_dict))
        for i in range(self.tbnum):
            tdSql.execute(f'create table {self.stbname}_{i} using {self.stbname} tags({self.tag_values[i]})')
        self.query_empty_stb()
        tdSql.execute('flush database db')
        tdSql.query(f'select count(tbname) from {self.stbname}')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 0)
        tdSql.query(f'SELECT count(*) from (select distinct tbname from {self.stbname})')
        tdSql.checkEqual(tdSql.queryResult[0][0],self.tbnum)
        for i in range(self.tbnum):
            self.insert_data(self.column_dict,f'{self.stbname}_{i}',self.rowNum)
        self.count_query_stb(self.column_dict,self.tag_dict,self.stbname,self.tbnum,self.rowNum)
        self.count_query_ctb(self.column_dict,self.tag_dict,self.stbname,self.tbnum,self.rowNum)
        tdSql.execute('flush database db')
        self.count_query_stb(self.column_dict,self.tag_dict,self.stbname,self.tbnum,self.rowNum)
        self.count_query_ctb(self.column_dict,self.tag_dict,self.stbname,self.tbnum,self.rowNum)
        tdSql.execute('drop database db')

    def check_count_with_sma_data(self):
        sql_file = os.path.join(os.path.dirname(__file__), "count_test.sql")
        
        with open(sql_file, 'r', encoding='utf-8') as f:
            sql_content = f.read()
        current_dir = os.path.dirname(__file__)
        csv_file_path = os.path.join(current_dir, "count_test.csv")
        if platform.system() == 'Windows':
            csv_file_path = csv_file_path.replace('\\', '\\\\')
        modified_content = sql_content.replace('CSV_PATH', csv_file_path)
        temp_sql_file = os.path.join(current_dir, "temp_count_test.sql")
        with open(temp_sql_file, 'w', encoding='utf-8') as f:
            f.write(modified_content)

        os.system(f'taos -f {temp_sql_file}')
        tdSql.query('select count(c_1) from d2.t2 where c_1 < 10', queryTimes=1)
        tdSql.checkData(0, 0, 0)
        tdSql.query('select count(c_1), min(c_1),tbname from d2.can partition by tbname order by 3', queryTimes=1)
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, 't1')

        tdSql.checkData(1, 0, 15)
        tdSql.checkData(1, 1, 1471617148940980000)
        tdSql.checkData(1, 2, 't2')

        tdSql.checkData(2, 0, 0)
        tdSql.checkData(2, 1, None)
        tdSql.checkData(2, 2, 't3')

    def test_count(self):
        """summary: xxx

        description: xxx

        Since: xxx

        Labels: common,ci,integration,functional

        Jira: xxx

        Catalog:
            - xxx:xxx

        History:
            - xxx
            - xxx

        """

        self.check_count_with_sma_data()
        self.check_stb()
        self.check_ntb()
        #tdSql.close()


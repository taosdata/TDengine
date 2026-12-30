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

import os
from new_test_framework.utils import tdLog, tdSql
from new_test_framework.utils.pathFinding import find_proj_path
import platform
from time import sleep

class TestMergefilesttquery:
    def setup_class(cls):
        cls.replicaVar = 1  # 设置默认副本数
        tdLog.debug(f"start to excute {__file__}")
        #tdSql.init(conn.cursor(), logSql)
        cls.rowNum = 10
        cls.ts = 1537146000000

    def getPath(self, tool="taosBenchmark"):
        if (platform.system().lower() == 'windows'):
            tool = tool + ".exe"
        selfPath = os.path.dirname(os.path.realpath(__file__))

        projPath = find_proj_path(selfPath)

        paths = []
        for root, dirs, files in os.walk(projPath):
            if ((tool) in files):
                rootRealPath = os.path.dirname(os.path.realpath(root))
                if ("packaging" not in rootRealPath):
                    paths.append(os.path.join(root, tool))
                    break
        if (len(paths) == 0):
            tdLog.exit("taosBenchmark not found!")
            return
        else:
            tdLog.info("taosBenchmark found in %s" % paths[0])
            return paths[0]    
        
    def test_mergeFileSttQuery(self):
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

        binPath = self.getPath()
        tdLog.debug("insert full data block that has first time '2021-10-02 00:00:00.001' and flush db")
        os.system(f"{binPath} -f ./2-query/megeFileSttQuery.json")
        tdSql.execute("flush database db;")
        
        tdLog.debug("insert only a piece of data that is behind the time that already exists and flush db")
        tdSql.execute("insert into  db.d0 values ('2021-10-01 23:59:59.990',12.793,208,0.84) ;")
        tdSql.execute("flush database db;")
        tdLog.debug("check data")
        sleep(1)
        tdSql.query("select count(*) from db.d0;")
        tdSql.checkData(0,0,10001)
        tdSql.execute("drop database db;")

        tdLog.debug("insert full data block that has first time '2021-10-02 00:00:00.001' and flush db")
        os.system(f"{binPath} -f ./2-query/megeFileSttQuery.json")
        tdSql.execute("flush database db;")
        
        tdLog.debug("insert  four pieces of disorder data, and the time range covers the data file that was previously placed on disk and flush db")
        os.system(f"{binPath} -f ./2-query/megeFileSttQueryUpdate.json")
        tdSql.execute("flush database db;")
        tdLog.debug("check data")
        tdSql.query("select count(*) from db.d0;",queryTimes=3)
        tdSql.checkData(0,0,10004)
        tdSql.query("select ts from db.d0 limit 5;")
        tdSql.checkData(0, 0, '2021-10-02 00:00:00.001')
        tdSql.checkData(1, 0, '2021-10-02 00:01:00.000')

        tdLog.debug("update the same disorder data and flush db")
        os.system(f"{binPath} -f ./2-query/megeFileSttQueryUpdate.json")
        tdSql.query("select ts from db.d0 limit 5;")
        tdSql.checkData(0, 0, '2021-10-02 00:00:00.001')
        tdSql.checkData(1, 0, '2021-10-02 00:01:00.000')        
        tdSql.execute("flush database db;")
        tdSql.query("select ts from db.d0 limit 5;")
        tdSql.checkData(0, 0, '2021-10-02 00:00:00.001')
        tdSql.checkData(1, 0, '2021-10-02 00:01:00.000')

        #tdSql.close()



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

from ntpath import join
import time
import socket
import threading

from new_test_framework.utils import tdLog, tdSql, tdCom, tmqCom
import sys
import os
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

class TestCase:
    def setup_class(cls):
        tdLog.debug(f"start to excute {__file__}")
        cls.dnodes = 5
        cls.mnodes = 3
        cls.idIndex = 0
        cls.roleIndex = 2
        cls.mnodeStatusIndex = 3
        cls.mnodeEpIndex = 1
        cls.dnodeStatusIndex = 4
        cls.mnodeCheckCnt    = 10
        cls.host = socket.gethostname()
        cls.startPort = 6030
        cls.portStep = 100
        cls.dnodeOfLeader = 0


    def tmqCase1(self):
        tdLog.printNoPrefix("======== test case 1: topic: select * from stb, while consume, add column int-A/bianry-B/float-C, and then modify B, drop C")
        tdLog.printNoPrefix("add tag int-A/bianry-B/float-C, and then rename A, modify B, drop C, set t2")
        paraDict = {'dbName':     'db1',
                    'dropFlag':   1,
                    'event':      '',
                    'vgroups':    4,
                    'stbName':    'stb',
                    'colPrefix':  'c',
                    'tagPrefix':  't',
                    'colSchema':   [{'type': 'INT', 'count':2}, {'type': 'binary', 'len':20, 'count':1}, {'type': 'TIMESTAMP', 'count':1}],
                    'tagSchema':   [{'type': 'INT', 'count':1}, {'type': 'binary', 'len':20, 'count':1}],
                    'ctbPrefix':  'ctb',
                    'ctbStartIdx': 0,
                    'ctbNum':     1,
                    'rowsPerTbl': 10000,
                    'batchNum':   10,
                    'startTs':    1640966400000,  # 2022-01-01 00:00:00.000
                    'pollDelay':  10,
                    'showMsg':    1,
                    'showRow':    1}

        topicNameList = ['topic1']
        expectRowsList = []
        queryStringList = []
        tmqCom.initConsumerTable()
        tdCom.create_database(tdSql, paraDict["dbName"],paraDict["dropFlag"], vgroups=4,replica=1)
        tdLog.info("create stb")
        tdCom.create_stable(tdSql, dbname=paraDict["dbName"],stbname=paraDict["stbName"], column_elm_list=paraDict['colSchema'], tag_elm_list=paraDict['tagSchema'])
        tdLog.info("create ctb")
        tdCom.create_ctable(tdSql, dbname=paraDict["dbName"],stbname=paraDict["stbName"],tag_elm_list=paraDict['tagSchema'],count=paraDict["ctbNum"], default_ctbname_prefix=paraDict['ctbPrefix'])
        # tdLog.info("async insert data")
        # pThread = tmqCom.asyncInsertData(paraDict)
        tmqCom.insert_data_2(tdSql,paraDict["dbName"],paraDict["ctbPrefix"],paraDict["ctbNum"],paraDict["rowsPerTbl"],paraDict["batchNum"],paraDict["startTs"],paraDict["ctbStartIdx"])

        tdLog.info("create topics from stb with filter")
        queryStringList.append("select * from %s.%s" %(paraDict['dbName'], paraDict['stbName']))
        sqlString = "create topic %s as %s" %(topicNameList[0], queryStringList[0])
        tdLog.info("create topic sql: %s"%sqlString)
        tdSql.execute(sqlString)
        tdSql.query(queryStringList[0])
        expectRowsList.append(tdSql.getRows())

        # init consume info, and start tmq_sim, then check consume result
        tdLog.info("insert consume info to consume processor")
        consumerId   = 0
        expectrowcnt = paraDict["rowsPerTbl"] * paraDict["ctbNum"]
        topicList    = topicNameList[0]
        ifcheckdata  = 1
        ifManualCommit = 1
        keyList      = 'group.id:cgrp1, enable.auto.commit:true, auto.commit.interval.ms:6000, auto.offset.reset:earliest'
        tmqCom.insertConsumerInfo(consumerId, expectrowcnt,topicList,keyList,ifcheckdata,ifManualCommit)

        dstFile = tmqCom.getResultFileByTaosShell(consumerId, queryStringList[0])

        tdLog.info("start consume processor")
        tmqCom.startTmqSimProcess(paraDict['pollDelay'],paraDict["dbName"],paraDict['showMsg'], paraDict['showRow'])

        tdLog.info("wait the notify info of start consume, then alter schema")
        tmqCom.getStartConsumeNotifyFromTmqsim()

        # add column double-A/bianry-B/double-C, and then modify B, drop C
        sqlString = "alter table %s.%s add column newc1 double"%(paraDict["dbName"],paraDict['stbName'])
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s add column newc2 binary(16)"%(paraDict["dbName"],paraDict['stbName'])
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s add column newc3 double"%(paraDict["dbName"],paraDict['stbName'])
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s modify column newc2 binary(32)"%(paraDict["dbName"],paraDict['stbName'])
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s drop column newc3"%(paraDict["dbName"],paraDict['stbName'])
        tdSql.execute(sqlString)
        # add tag double-A/bianry-B/double-C, and then rename A, modify B, drop C, set t1
        sqlString = "alter table %s.%s add tag newt1 double"%(paraDict["dbName"],paraDict['stbName'])
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s add tag newt2 binary(16)"%(paraDict["dbName"],paraDict['stbName'])
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s add tag newt3 double"%(paraDict["dbName"],paraDict['stbName'])
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s rename tag newt1 newt1n"%(paraDict["dbName"],paraDict['stbName'])
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s modify tag newt2 binary(32)"%(paraDict["dbName"],paraDict['stbName'])
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s drop tag newt3"%(paraDict["dbName"],paraDict['stbName'])
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s0 set tag newt2='new tag'"%(paraDict["dbName"],paraDict['ctbPrefix'])
        tdSql.execute(sqlString)

        tdLog.info("check the consume result")
        tdSql.query(queryStringList[0])
        expectRowsList.append(tdSql.getRows())

        expectRows = 1
        resultList = tmqCom.selectConsumeResult(expectRows)

        tdLog.info("expect consume rows: %d"%(expectRowsList[0]))
        tdLog.info("act consume rows: %d"%(resultList[0]))

        if expectRowsList[0] != resultList[0]:
            tdLog.exit("0 tmq consume rows error!")

        tmqCom.checkTmqConsumeFileContent(consumerId, dstFile)

        time.sleep(10)
        for i in range(len(topicNameList)):
            tdSql.query("drop topic %s"%topicNameList[i])

        tdLog.printNoPrefix("======== test case 1 end ...... ")

    def tmqCase2(self):
        tdLog.printNoPrefix("======== test case 2: topic: select * from ntb, while consume, add column int-A/bianry-B/float-C, and then rename A, modify B, drop C")
        paraDict = {'dbName':     'db1',
                    'dropFlag':   1,
                    'event':      '',
                    'vgroups':    4,
                    'stbName':    'stb',
                    'colPrefix':  'c',
                    'tagPrefix':  't',
                    'colSchema':   [{'type': 'INT', 'count':2}, {'type': 'binary', 'len':20, 'count':2}],
                    'tagSchema':   [{'type': 'INT', 'count':1}, {'type': 'binary', 'len':20, 'count':1}],
                    'ctbPrefix':  'ctb',
                    'ctbStartIdx': 0,
                    'ctbNum':     1,
                    'rowsPerTbl': 10000,
                    'batchNum':   10,
                    'startTs':    1640966400000,  # 2022-01-01 00:00:00.000
                    'pollDelay':  10,
                    'showMsg':    1,
                    'showRow':    1}

        ntbName = 'ntb'

        topicNameList = ['topic1']
        expectRowsList = []
        queryStringList = []
        tmqCom.initConsumerTable()
        tdCom.create_database(tdSql, paraDict["dbName"],paraDict["dropFlag"], vgroups=4,replica=1)
        tdLog.info("create stb")
        tdCom.create_stable(tdSql, dbname=paraDict["dbName"],stbname=paraDict["stbName"], column_elm_list=paraDict['colSchema'], tag_elm_list=paraDict['tagSchema'])
        tdLog.info("create ntb")
        tdCom.create_table(tdSql, dbname=paraDict["dbName"],tbname=ntbName,column_elm_list=paraDict['colSchema'],count=1)
        tdLog.info("start insert data ....")
        # pThread = tmqCom.asyncInsertData(paraDict)
        tdCom.insert_rows(tdSql, dbname=paraDict["dbName"], tbname=ntbName, column_ele_list=paraDict['colSchema'], start_ts_value=paraDict["startTs"], count=paraDict["rowsPerTbl"])
        tdLog.info("insert data end")

        tdLog.info("create topics from ntb with filter")
        queryStringList.append("select * from %s.%s" %(paraDict['dbName'], ntbName))
        sqlString = "create topic %s as %s" %(topicNameList[0], queryStringList[0])
        tdLog.info("create topic sql: %s"%sqlString)
        tdSql.execute(sqlString)
        tdSql.query(queryStringList[0])
        expectRowsList.append(tdSql.getRows())

        # init consume info, and start tmq_sim, then check consume result
        tdLog.info("insert consume info to consume processor")
        consumerId   = 0
        expectrowcnt = paraDict["rowsPerTbl"] * paraDict["ctbNum"]
        topicList    = topicNameList[0]
        ifcheckdata  = 1
        ifManualCommit = 1
        keyList      = 'group.id:cgrp1, enable.auto.commit:true, auto.commit.interval.ms:6000, auto.offset.reset:earliest'
        tmqCom.insertConsumerInfo(consumerId, expectrowcnt,topicList,keyList,ifcheckdata,ifManualCommit)

        dstFile = tmqCom.getResultFileByTaosShell(consumerId, queryStringList[0])

        tdLog.info("start consume processor")
        tmqCom.startTmqSimProcess(paraDict['pollDelay'],paraDict["dbName"],paraDict['showMsg'], paraDict['showRow'])

        tdLog.info("wait the notify info of start consume, then alter schema")
        tmqCom.getStartConsumeNotifyFromTmqsim()

        # add column double-A/bianry-B/double-C, and then rename A, modify B, drop C
        sqlString = "alter table %s.%s add column newc1 double"%(paraDict["dbName"],ntbName)
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s add column newc2 binary(16)"%(paraDict["dbName"],ntbName)
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s add column newc3 double"%(paraDict["dbName"],ntbName)
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s rename column newc1 newc1n"%(paraDict["dbName"],ntbName)
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s modify column newc2 binary(32)"%(paraDict["dbName"],ntbName)
        tdSql.execute(sqlString)
        sqlString = "alter table %s.%s drop column newc3"%(paraDict["dbName"],ntbName)
        tdSql.execute(sqlString)

        tdLog.info("check the consume result")
        tdSql.query(queryStringList[0])
        expectRowsList.append(tdSql.getRows())

        expectRows = 1
        resultList = tmqCom.selectConsumeResult(expectRows)

        tdLog.info("expect consume rows: %d"%(expectRowsList[0]))
        tdLog.info("act consume rows: %d"%(resultList[0]))

        if expectRowsList[0] != resultList[0]:
            tdLog.exit("0 tmq consume rows error!")

        tmqCom.checkTmqConsumeFileContent(consumerId, dstFile)

        time.sleep(10)
        for i in range(len(topicNameList)):
            tdSql.query("drop topic %s"%topicNameList[i])

        tdLog.printNoPrefix("======== test case 2 end ...... ")

    def test_tmq_alterschema(self):
        """Advanced: alter schema
        
        1. Create topic and subscribe
        2. Start consumption
        3. Execute ALTER TABLE ADD COLUMN
        4. Execute ALTER TABLE DROP COLUMN
        5. Execute ALTER TABLE MODIFY COLUMN
        6. Verify consumption continues
        7. Check schema compatibility
        
        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-12-23 Alex Duan Migrated from uncatalog/system-test/7-tmq/test_tmqAlterSchema.py

        """
        self.tmqCase1()
        self.tmqCase2()



event = threading.Event()

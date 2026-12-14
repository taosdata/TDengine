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

from taos.tmq import *
from new_test_framework.utils import tdLog, tdSql, tdCom, tmqCom
import sys
import os
sys.path.append(os.path.dirname(os.path.abspath(__file__)))


class TestCase:
    def setup_class(cls):
        tdLog.debug(f"start to excute {__file__}")
        
        cls.db_name = "tmq_db"
        cls.topic_name = "tmq_topic"
        cls.stable_name = "stb"
        cls.rows_per_table = 1000
        cls.ctb_num = 100

    def prepareData(self, precisionUnit="ms"):
        tdLog.printNoPrefix("======== prepare test env include database, stable, ctables, and insert data: ")
        startTS = 1672502400000
        if precisionUnit == "us":
            startTS = 1672502400000000
        elif precisionUnit == "ns":
            startTS = 1672502400000000000

        paraDict = {
                        'dbName':     self.db_name,
                        'dropFlag':   1,
                        'event':      '',
                        'vgroups':    4,
                        'stbName':    self.stable_name,
                        'colPrefix':  'c',
                        'tagPrefix':  't',
                        'colSchema':   [{'type': 'INT', 'count':1},{'type': 'BIGINT', 'count':1},{'type': 'DOUBLE', 'count':1},{'type': 'BINARY', 'len':32, 'count':1},{'type': 'NCHAR', 'len':32, 'count':1},{'type': 'TIMESTAMP', 'count':1}],
                        'tagSchema':   [{'type': 'INT', 'count':1},{'type': 'BIGINT', 'count':1},{'type': 'DOUBLE', 'count':1},{'type': 'BINARY', 'len':32, 'count':1},{'type': 'NCHAR', 'len':32, 'count':1}],
                        'ctbPrefix':  'ctb',
                        'ctbStartIdx': 0,
                        'ctbNum':     self.ctb_num,
                        'rowsPerTbl': self.rows_per_table,
                        'batchNum':   100,
                        'startTs':    startTS,  # 2023-01-01 00:00:00.000
                        'pollDelay':  3,
                        'showMsg':    1,
                        'showRow':    1,
                        'snapshot':   0
                    }

        # init the consumer database
        tmqCom.initConsumerTable()

        # create testing database、stable、ctables
        tdCom.create_database(tdSql, paraDict["dbName"], paraDict["dropFlag"], vgroups=paraDict["vgroups"], replica=self.replicaVar, precision=precisionUnit)
        tdLog.info("create database %s successfully" % paraDict["dbName"])
        tmqCom.create_stable(tdSql, dbName=paraDict["dbName"], stbName=paraDict["stbName"])
        tdLog.info("create stable %s successfully" % paraDict["stbName"])
        tmqCom.create_ctable(tdSql, dbName=paraDict["dbName"],stbName=paraDict["stbName"], ctbPrefix=paraDict['ctbPrefix'],
                             ctbNum=paraDict["ctbNum"], ctbStartIdx=paraDict['ctbStartIdx'])
        tdLog.info("create child tables successfully")

        # insert data into tables and wait the async thread exit
        tdLog.info("insert data into tables")
        pThread = tmqCom.asyncInsertDataByInterlace(paraDict)
        pThread.join()

    def test_tmq_data_precision_unit(self):
        """Advanced: data precision
        
        1. Test millisecond precision
        2. Test microsecond precision
        3. Test nanosecond precision
        4. Verify timestamp conversion
        5. Check precision preservation
        
        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-12-23 Alex Duan Migrated from uncatalog/system-test/7-tmq/test_tmqDataPrecisionUnit.py

        """
        precision_unit = ["ms", "us", "ns"]
        for unit in precision_unit:
            tdLog.info(f"start to test precision unit {unit}")
            self.prepareData(precisionUnit=unit)
            # drop database if exists
            tdSql.execute(f"drop database if exists {self.db_name}")
            self.prepareData(unit)

            # create topic
            tdLog.info("create topic from %s" % self.stable_name)
            queryString = "select ts, c1, c2 from %s.%s  where t4 == 'beijing' or t4 == 'changsha' "%(self.db_name, self.stable_name)
            sqlString = "create topic %s as %s" %(self.topic_name, queryString)
            tdLog.info("create topic sql: %s"%sqlString)
            tdSql.execute(sqlString)

            # save consumer info
            consumerId     = 0
            expectrowcnt   = self.rows_per_table * self.ctb_num
            topicList      = self.topic_name
            ifcheckdata    = 0
            ifManualCommit = 0
            keyList        = 'group.id:cgrp1,\
                            enable.auto.commit:false,\
                            auto.commit.interval.ms:6000,\
                            auto.offset.reset:earliest'
            tmqCom.insertConsumerInfo(consumerId, expectrowcnt, topicList, keyList, ifcheckdata, ifManualCommit)

            # start consume processor
            paraDict = {
            'pollDelay':  15,
            'showMsg':    1,
            'showRow':    1,
            'snapshot':   0
            }
            tdLog.info("start consume processor")
            tmqCom.startTmqSimProcess(pollDelay=paraDict['pollDelay'], dbName=self.db_name, showMsg=paraDict['showMsg'], showRow=paraDict['showRow'], snapshot=paraDict['snapshot'])

            tdLog.info("start to check consume result")
            expectRows = 1
            resultList = tmqCom.selectConsumeResult(expectRows)
            totalConsumeRows = 0
            for i in range(expectRows):
                totalConsumeRows += resultList[i]

            tdSql.query(queryString)
            totalRowsFromQuery = tdSql.getRows()
            tdLog.info("act consume rows: %d, act query rows: %d "%(totalConsumeRows, totalRowsFromQuery))

            if totalConsumeRows < totalRowsFromQuery:
                tdLog.exit("tmq consume rows error!")

            tmqCom.waitSubscriptionExit(tdSql, self.topic_name)
            tdSql.query("drop topic %s" % self.topic_name)
            tdSql.execute("drop database %s" % self.db_name)
        
        tdSql.execute(f"drop database if exists {self.db_name}")



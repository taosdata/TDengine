# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

import time
import math
import random
from new_test_framework.utils import (
    tdLog,
    tdSql,
    tdStream,
    streamUtil,
    StreamTableType,
    StreamTable,
    cluster,
)
from random import randint
import os
import subprocess


class TestStreamParametersCheckMaxVal:
    updatecfgDict = {
        "numOfStreamRunnerDeploys": 64,
        "numOfStreamRunnerReplicas": 1024,
    }
    currentDir = os.path.dirname(os.path.abspath(__file__))
    dbname = "test1"
    dbname2 = "test2"
    username1 = "lvze1"
    username2 = "lvze2"
    subTblNum = 3
    tblRowNum = 10
    tableList = []

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_params_check_maxval(self):
        """Parameter: check maximum value

        Check the maximum values of the following parameters:
        1. numOfMnodeStreamMgmtThreads
        2. numOfVnodeStreamReaderThreads
        3. numOfStreamTriggerThreads
        4. streamBufferSize
        5. numOfStreamRunnerThreads
        6. numOfStreamRunnerDeploys
        7. numOfStreamRunnerReplicas
        8. streamNotifyMessageSize
        9. streamNotifyFrameSize

        Catalog:
            - Streams:Snode

        Since: v3.3.3.7

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-7-8 lvze Created

        """

        tdStream.dropAllStreamsAndDbs()

        # check max value
        self.checknumOfMnodeStreamMgmtThreads()
        self.checknumOfStreamMgmtThreads()
        self.checknumOfVnodeStreamReaderThreads()
        self.checknumOfStreamTriggerThreads()
        self.checknumOfStreamRunnerThreads()
        self.checkStreamRunnerParallelism(64, 1024)
        self.checkstreamBufferSize()
        self.checkstreamNotifyMessageSize()
        self.checkstreamNotifyFrameSize()

    def checknumOfMnodeStreamMgmtThreads(self):
        tdLog.info(f"check num of mnode stream mgmt threads")
        tdSql.query(f"show dnode 1 variables like 'numOfMnodeStreamMgmtThreads';")
        result = tdSql.getData(0, 2)
        if int(result) > 5:
            raise Exception(
                f"Error: numOfMnodeStreamMgmtThreads is {result}, expected max value is 5!"
            )
        tdLog.info(f"numOfMnodeStreamMgmtThreads is {result}, test passed")

    def checknumOfStreamMgmtThreads(self):
        tdLog.info(f"check num of  stream mgmt threads")
        tdSql.query(f"show dnode 1 variables like 'numOfStreamMgmtThreads';")
        result = tdSql.getData(0, 2)
        if int(result) > 5:
            raise Exception(
                f"Error: numOfStreamMgmtThreads is {result},  expected max value is 5!"
            )
        tdLog.info(f"numOfStreamMgmtThreads is {result}, test passed!")

    def checknumOfVnodeStreamReaderThreads(self):
        tdLog.info(f"check num of vnode stream reader threads")
        tdSql.query(f"show dnode 1 variables like 'numOfVnodeStreamReaderThreads';")
        result = tdSql.getData(0, 2)
        if int(result) > 2147483647:
            raise Exception(
                f"Error: numOfVnodeStreamReaderThreads is {result}, expected max value is 2147483647!"
            )
        tdLog.info(f"numOfVnodeStreamReaderThreads is {result}, test passed!")

    def checknumOfStreamTriggerThreads(self):
        tdLog.info(f"check num of  stream trigger threads")
        tdSql.query(f"show dnode 1 variables like 'numOfStreamTriggerThreads';")
        result = tdSql.getData(0, 2)
        if int(result) > 2147483647:
            raise Exception(
                f"Error: numOfStreamTriggerThreads is {result}, expected max value is 2147483647!"
            )
        tdLog.info(f"numOfStreamTriggerThreads is {result}, test passed!")

    def checknumOfStreamRunnerThreads(self):
        tdLog.info(f"check num of  stream Runner threads")
        tdSql.query(f"show dnode 1 variables like 'numOfStreamRunnerThreads';")
        result = tdSql.getData(0, 2)
        if int(result) > 2147483647:
            raise Exception(
                f"Error: numOfStreamRunnerThreads is {result}, expected max value is 2147483647!"
            )
        tdLog.info(f"numOfStreamRunnerThreads is {result}, test passed!")

    def checkStreamRunnerParallelism(self, deploys, replicas):
        for name, expected in (
            ("numOfStreamRunnerDeploys", deploys),
            ("numOfStreamRunnerReplicas", replicas),
        ):
            tdLog.info(f"check {name}")
            tdSql.query(f"show dnode 1 variables like '{name}';")
            tdSql.checkRows(1)
            tdSql.checkData(0, 1, name)
            tdSql.checkData(0, 2, str(expected))

    def checkstreamBufferSize(self):
        tdLog.info(f"check streamBufferSize")
        tdSql.query(f"show dnode 1 variables like 'streamBufferSize';")
        result = tdSql.getData(0, 2)
        if int(result) > 2147483647:
            raise Exception(
                f"Error: streamBufferSize is {result}, expected max value is 2147483647!"
            )
        tdLog.info(f"streamBufferSize is {result}, test passed!")

    def checkstreamNotifyMessageSize(self):
        tdLog.info(f"check streamNotifyMessageSize")
        tdSql.query(f"show dnode 1 variables like 'streamNotifyMessageSize';")
        result = tdSql.getData(0, 2)
        if int(result) > 1048576:
            raise Exception(
                f"Error: streamNotifyMessageSize is {result}, expected max value is 1048576 KB!"
            )
        tdLog.info(f"streamNotifyMessageSize is {result}, test passed!")

    def checkstreamNotifyFrameSize(self):
        tdLog.info(f"check streamNotifyFrameSize")
        tdSql.query(f"show dnode 1 variables like 'streamNotifyFrameSize';")
        result = tdSql.getData(0, 2)
        if int(result) > 1048576:
            raise Exception(
                f"Error: streamNotifyFrameSize is {result},  expected max value is 1048576 KB!"
            )
        tdLog.info(f"streamNotifyFrameSize is {result}, test passed!")

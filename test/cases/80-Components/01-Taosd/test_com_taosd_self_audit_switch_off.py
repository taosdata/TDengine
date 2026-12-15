# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

from new_test_framework.utils import tdLog, tdSql, tdDnodes, cluster
import time
import platform

serverPort = '6030'
hostname = "localhost" #socket.gethostname()

class TestTaosdSelfAudit:
    global hostname
    global serverPort
    if (platform.system().lower() == 'windows' and not tdDnodes.dnodes[0].remoteIP == ""):
        try:
            config = eval(tdDnodes.dnodes[0].remoteIP )
            hostname = config["host"]
        except Exception:
            hostname = tdDnodes.dnodes[0].remoteIP
    clientCfgDict = {'serverPort': '', 'firstEp': '', 'secondEp':'', 'rpcDebugFlag':'135', 'fqdn':''}
    clientCfgDict["serverPort"]    = serverPort
    clientCfgDict["firstEp"]       = hostname + ':' + serverPort
    clientCfgDict["secondEp"]      = hostname + ':' + serverPort
    clientCfgDict["fqdn"]          = hostname

    updatecfgDict = {'clientCfg': {}, 'serverPort': '', 'firstEp': '', 'secondEp':'', 'debugFlag':'131', 'fqdn':''}
    updatecfgDict["clientCfg"]  = clientCfgDict
    updatecfgDict["serverPort"] = serverPort
    updatecfgDict["firstEp"]    = hostname + ':' + serverPort
    updatecfgDict["secondEp"]   = hostname + ':' + serverPort
    updatecfgDict["fqdn"]       = hostname

    updatecfgDict["debugFlag"]            = '131'
    updatecfgDict["vdebugFlag"]            = '143'
    updatecfgDict["ddebugFlag"]            = '131'
    updatecfgDict["mdebugFlag"]            = '131'
    updatecfgDict["rpcdebugFlag"]            = '131'
    updatecfgDict["qDebugFlag"]            = '131'
    updatecfgDict["smaDebugFlag"]            = '131'
    updatecfgDict["stDebugFlag"]            = '131'

    updatecfgDict["audit"]            = '1'
    updatecfgDict["monitorFqdn"]       = hostname
    updatecfgDict["auditLevel"]            = '5'
    updatecfgDict["auditHttps"]            = '0'
    updatecfgDict["auditSaveInSelf"]            = '0'
    updatecfgDict["auditUseToken"]            = '0'
    

    encryptConfig = {
        "svrKey": "sdfsadfasdfasfas",
        "dbKey": "sdfsadfasdfasfas",
        "dataKey": "sdfsadfasdfasfas",
        "generateConfig": True,
        "generateMeta": True,
        "generateData": True

    }

    print ("===================: ", updatecfgDict)

    def init(self, conn, logSql, replicaVar=1):
        self.replicaVar = int(replicaVar)
        tdLog.debug(f"start to excute {__file__}")
        tdSql.init(conn.cursor(), logSql)
        self.dnodes = cluster.dnodes

    def test_taosd_self_audit(self):
        """Taosd self audit
        
        1. Create database with vgroups 1
        2. set switch auditSaveInSelf 1
        2. Create super table and table
        3. Insert data into table
        4. Delete data from table
        5. Check info content valid
  
        Since: v3.4.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-1-15 dmchen init

        """
        tdSql.prepare()
        # time.sleep(2)

        tdLog.info("create audit database")
        sql = "create database audit is_audit 1 wal_level 2 vgroups 1 ENCRYPT_ALGORITHM 'SM4-CBC' PRECISION 'ns';"
        tdSql.execute(sql, queryTimes = 1)

        sql = "alter all dnodes 'auditSaveInSelf 1'"
        tdSql.execute(sql, queryTimes = 1)

        time.sleep(3)

        # 1 create user
        tdLog.info("create user")
        sql = "create user test pass '123456Ab@' sysinfo 0;"
        tdSql.execute(sql, queryTimes = 1)

        # 2 create stb
        tdLog.info("create stb")
        sql = "create table db.stb (ts timestamp, f int) tags (t int)"
        tdSql.execute(sql, queryTimes = 1)

        # 3 create tb, insert tb, select stb
        tdLog.info("create tb")
        sql = "create table db.tb using db.stb tags (1)"
        tdSql.execute(sql, queryTimes = 1)

        tdLog.info("insert tb")
        sql = "INSERT INTO db.tb USING db.stb TAGS (1) VALUES (NOW, 2);"
        tdSql.execute(sql, queryTimes = 1)

        tdLog.info("select stb")
        sql = "SELECT * FROM db.stb;"
        tdSql.query(sql)

        # 4 delete tb
        tdLog.info("delete tb")
        sql = "delete from db.tb"
        tdSql.execute(sql, queryTimes = 1)

        time.sleep(6)

        tdLog.info("check create user")
        sql = "select * from audit.operations where operation = 'createUser' and resource = 'test';"
        tdSql.query(sql)
        tdSql.checkRows(1)

        tdLog.info("check create stb")
        sql = "select * from audit.operations where operation = 'createStb' and resource = 'stb';"
        tdSql.query(sql)
        tdSql.checkRows(1)

        tdLog.info("check create tb")
        sql = "select * from audit.operations where operation = 'createTable';"
        tdSql.query(sql)
        tdSql.checkRows(1)

        tdLog.info("check insert tb")
        sql = "select * from audit.operations where operation = 'insert' and resource = 'tb';"
        tdSql.query(sql)
        tdSql.checkRows(1)

        tdLog.info("check select stb")
        sql = "select * from audit.operations where operation = 'select' and resource = 'stb';"
        tdSql.query(sql)
        tdSql.checkRows(1)
        tdLog.info("check delete tb")
        sql = "select * from audit.operations where operation = 'delete' and resource = 'tb';"
        tdSql.query(sql)
        tdSql.checkRows(1)

        tdLog.success(f"{__file__} successfully executed")


/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#endif

#include <gtest/gtest.h>
#include <iostream>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wwrite-strings"
#pragma GCC diagnostic ignored "-Wunused-function"
#pragma GCC diagnostic ignored "-Wunused-variable"
#pragma GCC diagnostic ignored "-Wsign-compare"
#pragma GCC diagnostic ignored "-Wformat"
#include <addr_any.h>

#include "catalog.h"
#include "catalogInt.h"
#include "os.h"
#include "stub.h"
#include "taos.h"
#include "tcompare.h"
#include "tdatablock.h"
#include "tdef.h"
#include "tglobal.h"
#include "tref.h"
#include "trpc.h"
#include "tvariant.h"
#include "ttimer.h"

namespace {

extern "C" int32_t ctgdGetClusterCacheNum(struct SCatalog *pCatalog, int32_t type);
extern "C" int32_t ctgdGetStatNum(char *option, void *res);
extern "C" int32_t ctgEnqueue(SCatalog *pCtg, SCtgCacheOperation *operation, bool *enqueued);

void ctgTestSetRspTableMeta();
void ctgTestSetRspCTableMeta();
void ctgTestSetRspSTableMeta();
void ctgTestSetRspMultiSTableMeta();
int32_t ctgTestRspDbVgroups(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp);

extern int32_t clientConnRefPool;

enum {
  CTGT_RSP_VGINFO = 1,
  CTGT_RSP_TBMETA,
  CTGT_RSP_CTBMETA,
  CTGT_RSP_STBMETA,
  CTGT_RSP_MSTBMETA,
  CTGT_RSP_INDEXINFO_E,
  CTGT_RSP_USERAUTH,
  CTGT_RSP_TBLCFG,
  CTGT_RSP_TBLINDEX,
  CTGT_RSP_DBCFG,
  CTGT_RSP_QNODELIST,
  CTGT_RSP_UDF,
  CTGT_RSP_SVRVER,
  CTGT_RSP_DNODElIST,
  CTGT_RSP_TBMETA_NOT_EXIST,
};

int8_t  ctgTestStop = false;
bool    ctgTestEnableSleep = false;
bool    ctgTestEnableLog = true;
bool    ctgTestDeadLoop = false;
int32_t ctgTestPrintNum = 10000;
int32_t ctgTestMTRunSec = 5;

int32_t  ctgTestCurrentVgVersion = 0;
int32_t  ctgTestVgVersion = 1;
int32_t  ctgTestVgNum = 10;
int32_t  ctgTestColNum = 2;
int32_t  ctgTestTagNum = 1;
int32_t  ctgTestQnodeNum = 3;
int32_t  ctgTestIndexNum = 3;
int32_t  ctgTestFuncNum = 2;
int32_t  ctgTestFuncType = 3;
int32_t  ctgTestSVersion = 1;
int32_t  ctgTestTVersion = 1;
int32_t  ctgTestSuid = 2;
uint64_t ctgTestDbId = 33;
uint64_t ctgTestNormalTblUid = 1;

uint64_t ctgTestClusterId = 0x1;
char    *ctgTestDbname = "1.db1";
char    *ctgTestTablename = "table1";
char    *ctgTestCTablename = "ctable1";
char    *ctgTestSTablename = "stable1";
char    *ctgTestUsername = "user1";
char    *ctgTestCurrentCTableName = NULL;
char    *ctgTestCurrentTableName = NULL;
char    *ctgTestCurrentSTableName = NULL;

int32_t ctgTestRspFunc[100] = {0};
int32_t ctgTestRspIdx = 0;

enum {
  CTGT_ASYNC_RSP_REQTYPE_MISMATCH = 1,
  CTGT_ASYNC_RSP_VIRTUAL_TABLE_NAME,
  CTGT_ASYNC_RSP_TSMA_NULL_STREAM_ADDR,
  CTGT_ASYNC_RSP_CHILD_TABLE,
  CTGT_ASYNC_RSP_VIRTUAL_CHILD_TABLE,
  CTGT_ASYNC_RSP_SUPER_TABLE,
};

typedef struct {
  tsem_t    sem;
  SMetaData meta;
  int32_t   code;
} SCtgTestAsyncResult;

int32_t ctgTestAsyncRspType = 0;

int64_t ctgTestMetaOwnerId = 0;
// number of table meta requests the mock vnode answered, and the request at which the frozen cache is released (0: never)
int32_t ctgTestMetaReqNum = 0;
int32_t ctgTestUnfreezeAtMetaReq = 0;
int64_t ctgTestAuthUserId = 1001;

int32_t ctgTestSerializeTableMetaRsp(STableMetaRsp *rsp, SBatchRspMsg *batchRsp) {
  int32_t len = tSerializeSTableMetaRsp(NULL, 0, rsp);
  if (len <= 0) {
    return TSDB_CODE_INVALID_MSG;
  }

  batchRsp->msg = taosMemoryMalloc(len);
  if (NULL == batchRsp->msg) {
    return terrno;
  }

  if (tSerializeSTableMetaRsp(batchRsp->msg, len, rsp) <= 0) {
    taosMemoryFreeClear(batchRsp->msg);
    return TSDB_CODE_INVALID_MSG;
  }

  batchRsp->msgLen = len;
  return TSDB_CODE_SUCCESS;
}

int32_t ctgTestBuildVirtualTableNameRsp(SBatchRspMsg *batchRsp) {
  STableMetaRsp rsp = {0};
  SSchema       schema[2] = {0};
  SSchemaExt    schemaExt[2] = {0};
  SColRef       colRef[2] = {0};

  TAOS_STRCPY(rsp.dbFName, ctgTestDbname);
  TAOS_STRCPY(rsp.tbName, "vctb1");
  TAOS_STRCPY(rsp.stbName, "vstb1");
  rsp.numOfColumns = 2;
  rsp.tableType = TSDB_VIRTUAL_CHILD_TABLE;
  rsp.sversion = 1;
  rsp.tversion = 1;
  rsp.rversion = 1;
  rsp.suid = 2;
  rsp.tuid = 3;
  rsp.vgId = 1;
  rsp.pSchemas = schema;
  rsp.pSchemaExt = schemaExt;
  rsp.numOfColRefs = 2;
  rsp.pColRefs = colRef;
  schema[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  schema[0].colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  schema[0].bytes = sizeof(int64_t);
  TAOS_STRCPY(schema[0].name, "ts");
  schema[1].type = TSDB_DATA_TYPE_INT;
  schema[1].colId = 2;
  schema[1].bytes = sizeof(int32_t);
  TAOS_STRCPY(schema[1].name, "value");
  colRef[0].id = PRIMARYKEY_TIMESTAMP_COL_ID;
  colRef[1].id = 2;

  return ctgTestSerializeTableMetaRsp(&rsp, batchRsp);
}

int32_t ctgTestBuildNormalTableMetaRsp(SBatchRspMsg *batchRsp) {
  STableMetaRsp rsp = {0};
  SSchema       schema[2] = {0};
  SSchemaExt    schemaExt[2] = {0};

  TAOS_STRCPY(rsp.dbFName, ctgTestDbname);
  TAOS_STRCPY(rsp.tbName, ctgTestTablename);
  rsp.numOfColumns = 2;
  rsp.tableType = TSDB_NORMAL_TABLE;
  rsp.sversion = 1;
  rsp.tversion = 1;
  rsp.tuid = 1;
  rsp.vgId = 1;
  rsp.ownerId = ctgTestMetaOwnerId;
  rsp.pSchemas = schema;
  rsp.pSchemaExt = schemaExt;
  schema[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  schema[0].colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  schema[0].bytes = sizeof(int64_t);
  TAOS_STRCPY(schema[0].name, "ts");
  schema[1].type = TSDB_DATA_TYPE_INT;
  schema[1].colId = 2;
  schema[1].bytes = sizeof(int32_t);
  TAOS_STRCPY(schema[1].name, "value");

  return ctgTestSerializeTableMetaRsp(&rsp, batchRsp);
}

int32_t ctgTestBuildTsmaRspWithNullStreamAddr(SBatchRspMsg *batchRsp) {
  STableTSMAInfoRsp rsp = {0};
  STableTSMAInfo    tsma = {0};
  STableTSMAInfo   *pTsma = &tsma;

  rsp.pTsmas = taosArrayInit(1, POINTER_BYTES);
  if (NULL == rsp.pTsmas) {
    return terrno;
  }

  TAOS_STRCPY(tsma.name, "tsma1");
  TAOS_STRCPY(tsma.tb, ctgTestTablename);
  TAOS_STRCPY(tsma.dbFName, ctgTestDbname);
  tsma.streamUid = 1;
  if (NULL == taosArrayPush(rsp.pTsmas, &pTsma)) {
    taosArrayDestroy(rsp.pTsmas);
    return terrno;
  }

  int32_t len = tSerializeTableTSMAInfoRsp(NULL, 0, &rsp);
  taosArrayDestroy(rsp.pTsmas);
  if (len <= 0) {
    return TSDB_CODE_INVALID_MSG;
  }

  batchRsp->msg = taosMemoryMalloc(len);
  if (NULL == batchRsp->msg) {
    return terrno;
  }

  rsp.pTsmas = taosArrayInit(1, POINTER_BYTES);
  if (NULL == rsp.pTsmas || NULL == taosArrayPush(rsp.pTsmas, &pTsma) ||
      tSerializeTableTSMAInfoRsp(batchRsp->msg, len, &rsp) <= 0) {
    taosArrayDestroy(rsp.pTsmas);
    taosMemoryFreeClear(batchRsp->msg);
    return TSDB_CODE_INVALID_MSG;
  }

  taosArrayDestroy(rsp.pTsmas);
  batchRsp->msgLen = len;
  return TSDB_CODE_SUCCESS;
}

int32_t ctgTestBuildUseDbRsp(SBatchRspMsg *batchRsp) {
  SRpcMsg req = {0};
  SRpcMsg rsp = {0};

  int32_t code = ctgTestRspDbVgroups(NULL, NULL, &req, &rsp);
  if (code) {
    return code;
  }

  batchRsp->msg = taosMemoryMalloc(rsp.contLen);
  if (NULL == batchRsp->msg) {
    rpcFreeCont(rsp.pCont);
    return terrno;
  }

  TAOS_MEMCPY(batchRsp->msg, rsp.pCont, rsp.contLen);
  rpcFreeCont(rsp.pCont);
  batchRsp->msgLen = rsp.contLen;
  return TSDB_CODE_SUCCESS;
}

// meta of a child table (answer of the vnode) and of its super table (answer of the mnode)
static int32_t ctgTestBuildTableMetaRspOfType(int8_t tableType, SBatchRspMsg *batchRsp) {
  STableMetaRsp rsp = {0};
  SSchema       schema[3] = {0};
  SSchemaExt    schemaExt[3] = {0};

  TAOS_STRCPY(rsp.dbFName, ctgTestDbname);
  TAOS_STRCPY(rsp.tbName, TSDB_SUPER_TABLE == tableType ? ctgTestSTablename : ctgTestCTablename);
  TAOS_STRCPY(rsp.stbName, ctgTestSTablename);
  rsp.numOfTags = 1;
  rsp.numOfColumns = 2;
  rsp.precision = 1;
  rsp.tableType = tableType;
  rsp.sversion = 1;
  rsp.tversion = 1;
  rsp.suid = 0x2;
  rsp.tuid = TSDB_SUPER_TABLE == tableType ? 0x2 : 0x3;
  rsp.vgId = TSDB_SUPER_TABLE == tableType ? 0 : 1;
  rsp.ownerId = ctgTestMetaOwnerId;
  rsp.pSchemas = schema;
  rsp.pSchemaExt = schemaExt;
  schema[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  schema[0].colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  schema[0].bytes = sizeof(int64_t);
  TAOS_STRCPY(schema[0].name, "ts");
  schema[1].type = TSDB_DATA_TYPE_INT;
  schema[1].colId = 2;
  schema[1].bytes = sizeof(int32_t);
  TAOS_STRCPY(schema[1].name, "col1s");
  schema[2].type = TSDB_DATA_TYPE_BINARY;
  schema[2].colId = 3;
  schema[2].bytes = 12;
  TAOS_STRCPY(schema[2].name, "tag1s");

  return ctgTestSerializeTableMetaRsp(&rsp, batchRsp);
}

static int32_t ctgTestBuildVirtualChildMetaRsp(SBatchRspMsg *batchRsp) {
  STableMetaRsp rsp = {0};
  SSchema       schema[3] = {0};
  SSchemaExt    schemaExt[3] = {0};
  SColRef       colRef[2] = {0};

  TAOS_STRCPY(rsp.dbFName, ctgTestDbname);
  TAOS_STRCPY(rsp.tbName, ctgTestCTablename);
  TAOS_STRCPY(rsp.stbName, ctgTestSTablename);
  rsp.numOfTags = 1;
  rsp.numOfColumns = 2;
  rsp.precision = 1;
  rsp.tableType = TSDB_VIRTUAL_CHILD_TABLE;
  rsp.sversion = 1;
  rsp.tversion = 1;
  rsp.rversion = 1;
  rsp.suid = 0x2;
  rsp.tuid = 0x3;
  rsp.vgId = 1;
  rsp.ownerId = ctgTestMetaOwnerId;
  rsp.pSchemas = schema;
  rsp.pSchemaExt = schemaExt;
  rsp.numOfColRefs = 2;
  rsp.pColRefs = colRef;
  schema[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  schema[0].colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  schema[0].bytes = sizeof(int64_t);
  TAOS_STRCPY(schema[0].name, "ts");
  schema[1].type = TSDB_DATA_TYPE_INT;
  schema[1].colId = 2;
  schema[1].bytes = sizeof(int32_t);
  TAOS_STRCPY(schema[1].name, "col1s");
  schema[2].type = TSDB_DATA_TYPE_BINARY;
  schema[2].colId = 3;
  schema[2].bytes = 12;
  TAOS_STRCPY(schema[2].name, "tag1s");
  colRef[0].id = PRIMARYKEY_TIMESTAMP_COL_ID;
  colRef[1].id = 2;

  return ctgTestSerializeTableMetaRsp(&rsp, batchRsp);
}

// an ordinary user: enabled, not super, no privilege on any table, so the table level check needs the table meta
int32_t ctgTestBuildOrdinaryUserAuthRsp(SBatchRspMsg *batchRsp) {
  SGetUserAuthRsp userRsp = {0};
  TAOS_STRCPY(userRsp.user, ctgTestUsername);
  userRsp.version = 1;
  userRsp.superAuth = 0;
  userRsp.enable = 1;
  userRsp.userId = ctgTestAuthUserId;

  int32_t len = tSerializeSGetUserAuthRsp(NULL, 0, &userRsp);
  int32_t code = TSDB_CODE_SUCCESS;
  if (len <= 0) {
    code = TSDB_CODE_INVALID_MSG;
  } else {
    batchRsp->msg = taosMemoryMalloc(len);
    if (NULL == batchRsp->msg) {
      code = terrno;
    } else if (tSerializeSGetUserAuthRsp(batchRsp->msg, len, &userRsp) <= 0) {
      taosMemoryFreeClear(batchRsp->msg);
      code = TSDB_CODE_INVALID_MSG;
    } else {
      batchRsp->msgLen = len;
    }
  }
  return code;
}

int32_t ctgTestBuildAsyncBatchRsp(SMsgSendInfo *pInfo, SDataBuf *pMsg) {
  SBatchReq batchReq = {0};
  SBatchRsp batchRsp = {0};
  int32_t   code = tDeserializeSBatchReq(pInfo->msgInfo.pData, pInfo->msgInfo.len, &batchReq);
  if (code) {
    return code;
  }

  batchRsp.pRsps = taosArrayInit(taosArrayGetSize(batchReq.pMsgs), sizeof(SBatchRspMsg));
  if (NULL == batchRsp.pRsps) {
    taosArrayDestroyEx(batchReq.pMsgs, tFreeSBatchReqMsg);
    return terrno;
  }

  for (int32_t i = 0; i < taosArrayGetSize(batchReq.pMsgs); ++i) {
    SBatchMsg *req = (SBatchMsg *)taosArrayGet(batchReq.pMsgs, i);
    if (NULL == req) {
      code = TSDB_CODE_INVALID_MSG;
      break;
    }

    SBatchRspMsg rsp = {.reqType = req->msgType, .msgIdx = req->msgIdx, .rspCode = TSDB_CODE_SUCCESS};
    if (CTGT_ASYNC_RSP_REQTYPE_MISMATCH == ctgTestAsyncRspType) {
      rsp.reqType = TDMT_MND_QNODE_LIST;
    } else if (TDMT_MND_USE_DB == req->msgType) {
      code = ctgTestBuildUseDbRsp(&rsp);
    } else if (TDMT_VND_TABLE_NAME == req->msgType) {
      code = ctgTestBuildVirtualTableNameRsp(&rsp);
    } else if (TDMT_VND_TABLE_META == req->msgType) {
      if (++ctgTestMetaReqNum == ctgTestUnfreezeAtMetaReq) {
        (void)ctgdEnableDebug(const_cast<char *>("stopUpdate"), false);
      }
      if (CTGT_ASYNC_RSP_CHILD_TABLE == ctgTestAsyncRspType) {
        code = ctgTestBuildTableMetaRspOfType(TSDB_CHILD_TABLE, &rsp);
      } else if (CTGT_ASYNC_RSP_VIRTUAL_CHILD_TABLE == ctgTestAsyncRspType) {
        code = ctgTestBuildVirtualChildMetaRsp(&rsp);
      } else if (CTGT_ASYNC_RSP_SUPER_TABLE == ctgTestAsyncRspType) {
        code = ctgTestBuildTableMetaRspOfType(TSDB_SUPER_TABLE, &rsp);
      } else {
        code = ctgTestBuildNormalTableMetaRsp(&rsp);
      }
    } else if (TDMT_MND_TABLE_META == req->msgType) {
      code = ctgTestBuildTableMetaRspOfType(TSDB_SUPER_TABLE, &rsp);
    } else if (TDMT_MND_GET_USER_AUTH == req->msgType) {
      code = ctgTestBuildOrdinaryUserAuthRsp(&rsp);
    } else if (TDMT_MND_GET_TABLE_TSMA == req->msgType) {
      code = ctgTestBuildTsmaRspWithNullStreamAddr(&rsp);
    } else {
      code = TSDB_CODE_INVALID_MSG;
    }

    if (code || NULL == taosArrayPush(batchRsp.pRsps, &rsp)) {
      tFreeSBatchRspMsg(&rsp);
      if (!code) {
        code = terrno;
      }
      break;
    }
  }

  if (TSDB_CODE_SUCCESS == code) {
    int32_t len = tSerializeSBatchRsp(NULL, 0, &batchRsp);
    if (len <= 0) {
      code = TSDB_CODE_INVALID_MSG;
    } else {
      pMsg->pData = taosMemoryMalloc(len);
      if (NULL == pMsg->pData) {
        code = terrno;
      } else if (tSerializeSBatchRsp(pMsg->pData, len, &batchRsp) <= 0) {
        taosMemoryFreeClear(pMsg->pData);
        code = TSDB_CODE_INVALID_MSG;
      } else {
        pMsg->len = len;
      }
    }
  }

  taosArrayDestroyEx(batchRsp.pRsps, tFreeSBatchRspMsg);
  taosArrayDestroyEx(batchReq.pMsgs, tFreeSBatchReqMsg);
  return code;
}

int32_t ctgTestDeliverAsyncBatchRsp(void *param) {
  SMsgSendInfo *pInfo = (SMsgSendInfo *)param;
  SDataBuf      rsp = {0};
  int32_t       code = ctgTestBuildAsyncBatchRsp(pInfo, &rsp);

  (void)(*pInfo->fp)(pInfo->param, &rsp, code);
  destroySendMsgInfo(pInfo);
  return TSDB_CODE_SUCCESS;
}

int32_t ctgTestAsyncSendMsgToServer(void *pTransporter, SEpSet *epSet, int64_t *pTransporterId, SMsgSendInfo *pInfo,
                                     bool persistHandle, void *rpcCtx) {
  int32_t code = taosAsyncExec(ctgTestDeliverAsyncBatchRsp, pInfo, NULL);
  if (code) {
    destroySendMsgInfo(pInfo);
  }
  return code;
}

void ctgTestSetAsyncBatchRsp() {
  static Stub stub;
  stub.set(asyncSendMsgToServerExt, ctgTestAsyncSendMsgToServer);
}

void ctgTestAsyncMetaCb(SMetaData *meta, void *param, int32_t code) {
  SCtgTestAsyncResult *result = (SCtgTestAsyncResult *)param;
  result->code = code;
  result->meta = *meta;
  TAOS_MEMSET(meta, 0, sizeof(*meta));
  EXPECT_EQ(tsem_post(&result->sem), 0);
}

void ctgTestInitTablesReq(SArray **pTablesReq, STablesReq **pTables, const char *tbName) {
  *pTablesReq = taosArrayInit(1, sizeof(STablesReq));
  ASSERT_NE(*pTablesReq, nullptr);

  STablesReq tables = {0};
  TAOS_STRCPY(tables.dbFName, ctgTestDbname);
  tables.pTables = taosArrayInit(1, sizeof(SName));
  ASSERT_NE(tables.pTables, nullptr);

  SName name = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(name.dbname, "db1");
  TAOS_STRCPY(name.tname, tbName);
  ASSERT_NE(taosArrayPush(tables.pTables, &name), nullptr);
  ASSERT_NE(taosArrayPush(*pTablesReq, &tables), nullptr);

  *pTables = (STablesReq *)taosArrayGet(*pTablesReq, 0);
  ASSERT_NE(*pTables, nullptr);
}

void ctgTestDestroyTablesReq(SArray *tablesReq) {
  STablesReq *tables = (STablesReq *)taosArrayGet(tablesReq, 0);
  if (NULL != tables) {
    taosArrayDestroy(tables->pTables);
  }
  taosArrayDestroy(tablesReq);
}

void ctgTestResetStop() { atomic_store_8(&ctgTestStop, false); }

void ctgTestRequestStop() { atomic_store_8(&ctgTestStop, true); }

bool ctgTestShouldStop() { return atomic_load_8(&ctgTestStop); }

void sendCreateDbMsg(void *shandle, SEpSet *pEpSet) {
  SCreateDbReq createReq = {0};
  TAOS_STRCPY(createReq.db, "1.db1");
  createReq.numOfVgroups = 2;
  createReq.buffer = -1;
  createReq.pageSize = -1;
  createReq.pages = -1;
  createReq.daysPerFile = 10;
  createReq.daysToKeep0 = 3650;
  createReq.daysToKeep1 = 3650;
  createReq.daysToKeep2 = 3650;
  createReq.minRows = 100;
  createReq.maxRows = 4096;
  createReq.walFsyncPeriod = 3000;
  createReq.walLevel = 1;
  createReq.precision = 0;
  createReq.compression = 2;
  createReq.replications = 1;
  createReq.strict = 1;
  createReq.cacheLast = 0;
  createReq.ignoreExist = 1;

  int32_t contLen = tSerializeSCreateDbReq(NULL, 0, &createReq);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSCreateDbReq(pReq, contLen, &createReq);
  ASSERT(contLen > 0);
  
  SRpcMsg rpcMsg = {0};
  rpcMsg.pCont = pReq;
  rpcMsg.contLen = contLen;
  rpcMsg.msgType = TDMT_MND_CREATE_DB;

  SRpcMsg rpcRsp = {0};
  ASSERT(0 == rpcSendRecv(shandle, pEpSet, &rpcMsg, &rpcRsp));

  ASSERT_EQ(rpcRsp.code, 0);
}

void ctgTestInitLogFile() {
  if (!ctgTestEnableLog) {
    return;
  }

  const char   *defaultLogFileNamePrefix = "catalogTest";
  const int32_t maxLogFileNum = 10;

  tsAsyncLog = 0;
  qDebugFlag = 159;
  tmrDebugFlag = 159;
  tsNumOfLogLines = 1000000000;
  TAOS_STRCPY(tsLogDir, TD_LOG_DIR_PATH);

  (void)ctgdEnableDebug("api", true);
  (void)ctgdEnableDebug("meta", true);
  (void)ctgdEnableDebug("cache", true);
  (void)ctgdEnableDebug("lock", true);

  if (taosInitLog(defaultLogFileNamePrefix, 1, false) < 0) {
    (void)printf("failed to open log file in directory:%s\n", tsLogDir);
    ASSERT(0);
  }
}

void ctgTestWaitExpiredMeta(SCatalog *pCtg, uint32_t expectedDbNum, uint32_t expectedStbNum) {
  uint32_t allDbNum = 0, allStbNum = 0;
  uint32_t dbScanNum = 0, stbScanNum = 0;
  uint32_t dbSlotNum = pCtg->dbRent.slotNum;
  uint32_t stbSlotNum = pCtg->stbRent.slotNum;
  uint32_t maxScanRetry = dbSlotNum > stbSlotNum ? dbSlotNum : stbSlotNum;
  const int32_t rentReadyWaitStepMs = 50;
  const int32_t maxRentReadyRetry = 1200;

  for (int32_t i = 0; i < maxRentReadyRetry; ++i) {
    uint32_t dbRentNum = ctgdGetClusterCacheNum(pCtg, CTG_DBG_DB_RENT_NUM);
    uint32_t stbRentNum = ctgdGetClusterCacheNum(pCtg, CTG_DBG_STB_RENT_NUM);
    if (dbRentNum >= expectedDbNum && stbRentNum >= expectedStbNum) {
      break;
    }

    taosMsleep(rentReadyWaitStepMs);
  }

  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_DB_RENT_NUM), expectedDbNum);
  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_STB_RENT_NUM), expectedStbNum);

  // This helper validates expired rent traversal, not the read throttle interval.
  for (uint32_t i = 0; i < maxScanRetry; ++i) {
    SDbCacheInfo   *dbs = NULL;
    SSTableVersion *stb = NULL;
    uint32_t        dbNum = 0, stbNum = 0;
    int32_t         code = 0;

    if (expectedDbNum > 0 && dbScanNum < dbSlotNum) {
      atomic_store_64(&pCtg->dbRent.lastReadMsec, 0);
      code = catalogGetExpiredDBs(pCtg, &dbs, &dbNum);
      ASSERT_EQ(code, 0);
      ++dbScanNum;
    }

    if (expectedStbNum > 0 && stbScanNum < stbSlotNum) {
      atomic_store_64(&pCtg->stbRent.lastReadMsec, 0);
      code = catalogGetExpiredSTables(pCtg, &stb, &stbNum);
      ASSERT_EQ(code, 0);
      ++stbScanNum;
    }

    if (dbNum) {
      (void)printf("got expired db,dbId:%" PRId64 "\n", dbs->dbId);
      taosMemoryFree(dbs);
    } else {
      (void)printf("no expired db\n");
    }

    if (stbNum) {
      (void)printf("got expired stb,suid:%" PRId64 ",dbFName:%s, stbName:%s\n", stb->suid, stb->dbFName, stb->stbName);
      taosMemoryFree(stb);
    } else {
      (void)printf("no expired stb\n");
    }

    if (allDbNum < expectedDbNum || expectedDbNum == 0) {
      allDbNum += dbNum;
    }
    if (allStbNum < expectedStbNum || expectedStbNum == 0) {
      allStbNum += stbNum;
    }

    if (allDbNum >= expectedDbNum && allStbNum >= expectedStbNum) {
      break;
    }
  }

  ASSERT_EQ(allDbNum, expectedDbNum);
  ASSERT_EQ(allStbNum, expectedStbNum);
}

class CatalogCleanupListener : public testing::EmptyTestEventListener {
 public:
  void OnTestEnd(const testing::TestInfo &testInfo) override {
    (void)testInfo;
    if (gCtgMgmt.pCluster) {
      catalogDestroy();
    }
  }
};

int32_t ctgTestGetVgNumFromVgVersion(int32_t vgVersion) {
  return ((vgVersion % 2) == 0) ? ctgTestVgNum - 2 : ctgTestVgNum;
}

void ctgTestBuildCTableMetaOutput(STableMetaOutput *output) {
  TAOS_MEMSET(output, 0, sizeof(STableMetaOutput));

  SName cn = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(cn.dbname, "db1");
  TAOS_STRCPY(cn.tname, ctgTestCTablename);

  SName sn = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(sn.dbname, "db1");
  TAOS_STRCPY(sn.tname, ctgTestSTablename);

  char db[TSDB_DB_FNAME_LEN] = {0};
  (void)tNameGetFullDbName(&cn, db);

  TAOS_STRCPY(output->dbFName, db);
  output->dbId = ctgTestDbId;
  SET_META_TYPE_BOTH_TABLE(output->metaType);

  TAOS_STRCPY(output->ctbName, cn.tname);
  TAOS_STRCPY(output->tbName, sn.tname);

  output->ctbMeta.vgId = 9;
  output->ctbMeta.tableType = TSDB_CHILD_TABLE;
  output->ctbMeta.uid = 3;
  output->ctbMeta.suid = 2;

  output->tbMeta =
      (STableMeta *)taosMemoryCalloc(1, sizeof(STableMeta) + sizeof(SSchema) * (ctgTestColNum + ctgTestColNum));
  ASSERT(NULL != output->tbMeta);
  output->tbMeta->vgId = 9;
  output->tbMeta->tableType = TSDB_SUPER_TABLE;
  output->tbMeta->uid = 2;
  output->tbMeta->suid = 2;

  output->tbMeta->tableInfo.numOfColumns = ctgTestColNum;
  output->tbMeta->tableInfo.numOfTags = ctgTestTagNum;

  output->tbMeta->sversion = ctgTestSVersion;
  output->tbMeta->tversion = ctgTestTVersion;

  output->vctbMeta = NULL;

  SSchema *s = NULL;
  s = &output->tbMeta->schema[0];
  s->type = TSDB_DATA_TYPE_TIMESTAMP;
  s->colId = 1;
  s->bytes = 8;
  TAOS_STRCPY(s->name, "ts");

  s = &output->tbMeta->schema[1];
  s->type = TSDB_DATA_TYPE_INT;
  s->colId = 2;
  s->bytes = 4;
  TAOS_STRCPY(s->name, "col1s");

  s = &output->tbMeta->schema[2];
  s->type = TSDB_DATA_TYPE_BINARY;
  s->colId = 3;
  s->bytes = 12;
  TAOS_STRCPY(s->name, "tag1s");
}

void ctgTestBuildDBVgroup(SDBVgInfo **pdbVgroup) {
  static int32_t vgVersion = ctgTestVgVersion + 1;
  int32_t        vgNum = 0;
  SVgroupInfo    vgInfo = {0};
  SDBVgInfo     *dbVgroup = (SDBVgInfo *)taosMemoryCalloc(1, sizeof(SDBVgInfo));
  ASSERT(NULL != dbVgroup);
  
  dbVgroup->vgVersion = vgVersion++;

  ctgTestCurrentVgVersion = dbVgroup->vgVersion;

  dbVgroup->hashMethod = 0;
  dbVgroup->hashPrefix = 0;
  dbVgroup->hashSuffix = 0;
  dbVgroup->vgHash = taosHashInit(ctgTestVgNum, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), true, HASH_ENTRY_LOCK);
  ASSERT(NULL != dbVgroup->vgHash);

  vgNum = ctgTestGetVgNumFromVgVersion(dbVgroup->vgVersion);
  uint32_t hashUnit = UINT32_MAX / vgNum;

  for (int32_t i = 0; i < vgNum; ++i) {
    vgInfo.vgId = i + 1;
    vgInfo.hashBegin = i * hashUnit;
    vgInfo.hashEnd = hashUnit * (i + 1) - 1;
    vgInfo.epSet.numOfEps = i % TSDB_MAX_REPLICA + 1;
    vgInfo.epSet.inUse = i % vgInfo.epSet.numOfEps;
    for (int32_t n = 0; n < vgInfo.epSet.numOfEps; ++n) {
      SEp *addr = &vgInfo.epSet.eps[n];
      TAOS_STRCPY(addr->fqdn, "a0");
      addr->port = n + 22;
    }

    ASSERT(0 == taosHashPut(dbVgroup->vgHash, &vgInfo.vgId, sizeof(vgInfo.vgId), &vgInfo, sizeof(vgInfo)));
  }

  *pdbVgroup = dbVgroup;
}

void ctgTestBuildSTableMetaRsp(STableMetaRsp *rspMsg) {
  TAOS_STRCPY(rspMsg->dbFName, ctgTestDbname);
  (void)sprintf(rspMsg->tbName, "%s", ctgTestSTablename);
  (void)sprintf(rspMsg->stbName, "%s", ctgTestSTablename);
  rspMsg->numOfTags = ctgTestTagNum;
  rspMsg->numOfColumns = ctgTestColNum;
  rspMsg->precision = 1 + 1;
  rspMsg->tableType = TSDB_SUPER_TABLE;
  rspMsg->sversion = ctgTestSVersion + 1;
  rspMsg->tversion = ctgTestTVersion + 1;
  rspMsg->suid = ctgTestSuid;
  rspMsg->tuid = ctgTestSuid;
  rspMsg->vgId = 1;

  rspMsg->pSchemas = (SSchema *)taosMemoryCalloc(rspMsg->numOfTags + rspMsg->numOfColumns, sizeof(SSchema));
  ASSERT(NULL != rspMsg->pSchemas);
  
  SSchema *s = NULL;
  s = &rspMsg->pSchemas[0];
  s->type = TSDB_DATA_TYPE_TIMESTAMP;
  s->colId = 1;
  s->bytes = 8;
  TAOS_STRCPY(s->name, "ts");

  s = &rspMsg->pSchemas[1];
  s->type = TSDB_DATA_TYPE_INT;
  s->colId = 2;
  s->bytes = 4;
  TAOS_STRCPY(s->name, "col1s");

  s = &rspMsg->pSchemas[2];
  s->type = TSDB_DATA_TYPE_BINARY;
  s->colId = 3;
  s->bytes = 12 + 1;
  TAOS_STRCPY(s->name, "tag1s");

  return;
}

int32_t ctgTestRspDbVgroups(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  SUseDbRsp usedbRsp = {0};
  TAOS_STRCPY(usedbRsp.db, ctgTestDbname);
  usedbRsp.vgVersion = ctgTestVgVersion;
  ctgTestCurrentVgVersion = ctgTestVgVersion;
  usedbRsp.vgNum = ctgTestVgNum;
  usedbRsp.hashMethod = 0;
  usedbRsp.uid = ctgTestDbId;
  usedbRsp.pVgroupInfos = taosArrayInit(usedbRsp.vgNum, sizeof(SVgroupInfo));
  ASSERT(NULL != usedbRsp.pVgroupInfos);
  
  uint32_t hashUnit = UINT32_MAX / ctgTestVgNum;
  for (int32_t i = 0; i < ctgTestVgNum; ++i) {
    SVgroupInfo vg = {0};
    vg.vgId = i + 1;
    vg.hashBegin = i * hashUnit;
    vg.hashEnd = hashUnit * (i + 1) - 1;
    if (i == ctgTestVgNum - 1) {
      vg.hashEnd = htonl(UINT32_MAX);
    }

    vg.epSet.numOfEps = i % TSDB_MAX_REPLICA + 1;
    vg.epSet.inUse = i % vg.epSet.numOfEps;
    for (int32_t n = 0; n < vg.epSet.numOfEps; ++n) {
      SEp *addr = &vg.epSet.eps[n];
      TAOS_STRCPY(addr->fqdn, "a0");
      addr->port = n + 22;
    }
    vg.numOfTable = i % 2;

    ASSERT(NULL != taosArrayPush(usedbRsp.pVgroupInfos, &vg));
  }

  int32_t contLen = tSerializeSUseDbRsp(NULL, 0, &usedbRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSUseDbRsp(pReq, contLen, &usedbRsp);
  ASSERT(contLen > 0);

  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;

  taosArrayDestroy(usedbRsp.pVgroupInfos);

  return 0;
}

int32_t ctgTestRspTableMeta(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  STableMetaRsp metaRsp = {0};
  TAOS_STRCPY(metaRsp.dbFName, ctgTestDbname);
  TAOS_STRCPY(metaRsp.tbName, ctgTestTablename);
  metaRsp.numOfTags = 0;
  metaRsp.numOfColumns = ctgTestColNum;
  metaRsp.precision = 1;
  metaRsp.tableType = TSDB_NORMAL_TABLE;
  metaRsp.sversion = ctgTestSVersion;
  metaRsp.tversion = ctgTestTVersion;
  metaRsp.suid = 0;
  metaRsp.tuid = ctgTestNormalTblUid++;
  metaRsp.vgId = 8;
  metaRsp.pSchemas = (SSchema *)taosMemoryMalloc((metaRsp.numOfTags + metaRsp.numOfColumns) * sizeof(SSchema));
  ASSERT(NULL != metaRsp.pSchemas);

  metaRsp.pSchemaExt = (SSchemaExt *)taosMemoryMalloc((metaRsp.numOfTags + metaRsp.numOfColumns) * sizeof(SSchemaExt));
  ASSERT(NULL != metaRsp.pSchemaExt);
  
  SSchema *s = NULL;
  s = &metaRsp.pSchemas[0];
  s->type = TSDB_DATA_TYPE_TIMESTAMP;
  s->colId = 1;
  s->bytes = 8;
  TAOS_STRCPY(s->name, "ts");

  s = &metaRsp.pSchemas[1];
  s->type = TSDB_DATA_TYPE_INT;
  s->colId = 2;
  s->bytes = 4;
  TAOS_STRCPY(s->name, "col1");

  int32_t contLen = tSerializeSTableMetaRsp(NULL, 0, &metaRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSTableMetaRsp(pReq, contLen, &metaRsp);
  ASSERT(contLen > 0);
  
  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;

  tFreeSTableMetaRsp(&metaRsp);

  return 0;
}

void ctgTestRspTableMetaNotExist(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  pRsp->code = CTG_ERR_CODE_TABLE_NOT_EXIST;
}

int32_t ctgTestRspCTableMeta(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  STableMetaRsp metaRsp = {0};
  TAOS_STRCPY(metaRsp.dbFName, ctgTestDbname);
  TAOS_STRCPY(metaRsp.tbName, ctgTestCurrentCTableName ? ctgTestCurrentCTableName : ctgTestCTablename);
  TAOS_STRCPY(metaRsp.stbName, ctgTestSTablename);
  metaRsp.numOfTags = ctgTestTagNum;
  metaRsp.numOfColumns = ctgTestColNum;
  metaRsp.precision = 1;
  metaRsp.tableType = TSDB_CHILD_TABLE;
  metaRsp.sversion = ctgTestSVersion;
  metaRsp.tversion = ctgTestTVersion;
  metaRsp.suid = 0x0000000000000002;
  metaRsp.tuid = 0x0000000000000003;
  metaRsp.vgId = 9;
  metaRsp.pSchemas = (SSchema *)taosMemoryMalloc((metaRsp.numOfTags + metaRsp.numOfColumns) * sizeof(SSchema));
  ASSERT(NULL != metaRsp.pSchemas);

  metaRsp.pSchemaExt = (SSchemaExt *)taosMemoryMalloc((metaRsp.numOfTags + metaRsp.numOfColumns) * sizeof(SSchemaExt));
  ASSERT(NULL != metaRsp.pSchemaExt);
  
  SSchema *s = NULL;
  s = &metaRsp.pSchemas[0];
  s->type = TSDB_DATA_TYPE_TIMESTAMP;
  s->colId = 1;
  s->bytes = 8;
  TAOS_STRCPY(s->name, "ts");

  s = &metaRsp.pSchemas[1];
  s->type = TSDB_DATA_TYPE_INT;
  s->colId = 2;
  s->bytes = 4;
  TAOS_STRCPY(s->name, "col1s");

  s = &metaRsp.pSchemas[2];
  s->type = TSDB_DATA_TYPE_BINARY;
  s->colId = 3;
  s->bytes = 12;
  TAOS_STRCPY(s->name, "tag1s");

  int32_t contLen = tSerializeSTableMetaRsp(NULL, 0, &metaRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSTableMetaRsp(pReq, contLen, &metaRsp);
  ASSERT(contLen > 0);


  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;

  tFreeSTableMetaRsp(&metaRsp);

  return 0;
}

int32_t ctgTestRspSTableMeta(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  STableMetaRsp metaRsp = {0};
  TAOS_STRCPY(metaRsp.dbFName, ctgTestDbname);
  TAOS_STRCPY(metaRsp.tbName, ctgTestCurrentSTableName ? ctgTestCurrentSTableName : ctgTestSTablename);
  TAOS_STRCPY(metaRsp.stbName, ctgTestSTablename);
  metaRsp.numOfTags = ctgTestTagNum;
  metaRsp.numOfColumns = ctgTestColNum;
  metaRsp.precision = 1;
  metaRsp.tableType = TSDB_SUPER_TABLE;
  metaRsp.sversion = ctgTestSVersion;
  metaRsp.tversion = ctgTestTVersion;
  metaRsp.suid = ctgTestSuid;
  metaRsp.tuid = ctgTestSuid + 1;
  metaRsp.vgId = 0;
  metaRsp.pSchemas = (SSchema *)taosMemoryMalloc((metaRsp.numOfTags + metaRsp.numOfColumns) * sizeof(SSchema));
  ASSERT(NULL != metaRsp.pSchemas);

  metaRsp.pSchemaExt = (SSchemaExt *)taosMemoryMalloc((metaRsp.numOfTags + metaRsp.numOfColumns) * sizeof(SSchemaExt));
  ASSERT(NULL != metaRsp.pSchemaExt);

  SSchema *s = NULL;
  s = &metaRsp.pSchemas[0];
  s->type = TSDB_DATA_TYPE_TIMESTAMP;
  s->colId = 1;
  s->bytes = 8;
  TAOS_STRCPY(s->name, "ts");

  s = &metaRsp.pSchemas[1];
  s->type = TSDB_DATA_TYPE_INT;
  s->colId = 2;
  s->bytes = 4;
  TAOS_STRCPY(s->name, "col1s");

  s = &metaRsp.pSchemas[2];
  s->type = TSDB_DATA_TYPE_BINARY;
  s->colId = 3;
  s->bytes = 12;
  TAOS_STRCPY(s->name, "tag1s");

  int32_t contLen = tSerializeSTableMetaRsp(NULL, 0, &metaRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSTableMetaRsp(pReq, contLen, &metaRsp);
  ASSERT(contLen > 0);

  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;

  tFreeSTableMetaRsp(&metaRsp);

  return 0;
}

int32_t ctgTestRspMultiSTableMeta(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  static int32_t idx = 1;

  STableMetaRsp metaRsp = {0};
  TAOS_STRCPY(metaRsp.dbFName, ctgTestDbname);
  (void)sprintf(metaRsp.tbName, "%s_%d", ctgTestSTablename, idx);
  (void)sprintf(metaRsp.stbName, "%s_%d", ctgTestSTablename, idx);
  metaRsp.numOfTags = ctgTestTagNum;
  metaRsp.numOfColumns = ctgTestColNum;
  metaRsp.precision = 1;
  metaRsp.tableType = TSDB_SUPER_TABLE;
  metaRsp.sversion = ctgTestSVersion;
  metaRsp.tversion = ctgTestTVersion;
  metaRsp.suid = ctgTestSuid + idx;
  metaRsp.tuid = ctgTestSuid + idx;
  metaRsp.vgId = 0;
  metaRsp.pSchemas = (SSchema *)taosMemoryMalloc((metaRsp.numOfTags + metaRsp.numOfColumns) * sizeof(SSchema));
  ASSERT(NULL != metaRsp.pSchemas);

  metaRsp.pSchemaExt = (SSchemaExt *)taosMemoryMalloc((metaRsp.numOfTags + metaRsp.numOfColumns) * sizeof(SSchemaExt));
  ASSERT(NULL != metaRsp.pSchemaExt);

  SSchema *s = NULL;
  s = &metaRsp.pSchemas[0];
  s->type = TSDB_DATA_TYPE_TIMESTAMP;
  s->colId = 1;
  s->bytes = 8;
  TAOS_STRCPY(s->name, "ts");

  s = &metaRsp.pSchemas[1];
  s->type = TSDB_DATA_TYPE_INT;
  s->colId = 2;
  s->bytes = 4;
  TAOS_STRCPY(s->name, "col1s");

  s = &metaRsp.pSchemas[2];
  s->type = TSDB_DATA_TYPE_BINARY;
  s->colId = 3;
  s->bytes = 12;
  TAOS_STRCPY(s->name, "tag1s");

  ++idx;

  int32_t contLen = tSerializeSTableMetaRsp(NULL, 0, &metaRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSTableMetaRsp(pReq, contLen, &metaRsp);
  ASSERT(contLen > 0);

  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;

  tFreeSTableMetaRsp(&metaRsp);

  return 0;
}

void ctgTestRspErrIndexInfo(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  pRsp->code = TSDB_CODE_MND_DB_INDEX_NOT_EXIST;
  pRsp->contLen = 0;
  pRsp->pCont = NULL;
}

void ctgTestRspUserAuth(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  SGetUserAuthRsp userRsp = {0};
  TAOS_STRCPY(userRsp.user, ctgTestUsername);
  userRsp.version = 1;
  userRsp.superAuth = 1;
  userRsp.enable = 1;

  int32_t contLen = tSerializeSGetUserAuthRsp(NULL, 0, &userRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSGetUserAuthRsp(pReq, contLen, &userRsp);
  ASSERT(contLen > 0);

  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;
}

void ctgTestRspTableCfg(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  static int32_t idx = 1;

  STableCfgRsp tblRsp = {0};
  TAOS_STRCPY(tblRsp.tbName, ctgTestTablename);
  tblRsp.numOfColumns = ctgTestColNum;

  tblRsp.pSchemas = (SSchema *)taosMemoryMalloc((tblRsp.numOfTags + tblRsp.numOfColumns) * sizeof(SSchema));
  ASSERT(tblRsp.pSchemas != NULL);

  tblRsp.pSchemaExt = (SSchemaExt *)taosMemoryMalloc((tblRsp.numOfTags + tblRsp.numOfColumns) * sizeof(SSchemaExt));
  ASSERT(NULL != tblRsp.pSchemaExt);

  SSchema *s = NULL;
  s = &tblRsp.pSchemas[0];
  s->type = TSDB_DATA_TYPE_TIMESTAMP;
  s->colId = 1;
  s->bytes = 8;
  TAOS_STRCPY(s->name, "ts");

  s = &tblRsp.pSchemas[1];
  s->type = TSDB_DATA_TYPE_INT;
  s->colId = 2;
  s->bytes = 4;
  TAOS_STRCPY(s->name, "col1");

  int32_t contLen = tSerializeSTableCfgRsp(NULL, 0, &tblRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSTableCfgRsp(pReq, contLen, &tblRsp);
  ASSERT(contLen > 0);

  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;

  tFreeSTableCfgRsp(&tblRsp);
}

void ctgTestRspTableIndex(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  static int32_t idx = 1;

  STableIndexRsp tblRsp = {0};
  TAOS_STRCPY(tblRsp.tbName, ctgTestSTablename);

  tblRsp.pIndex = taosArrayInit(ctgTestIndexNum, sizeof(STableIndexInfo));
  ASSERT(NULL != tblRsp.pIndex);
  
  STableIndexInfo info = {0};
  for (int32_t i = 0; i < ctgTestIndexNum; ++i) {
    info.interval = 1 + i;
    info.expr = (char *)taosMemoryCalloc(1, 10);
    ASSERT(NULL != taosArrayPush(tblRsp.pIndex, &info));
  }

  int32_t contLen = tSerializeSTableIndexRsp(NULL, 0, &tblRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSTableIndexRsp(pReq, contLen, &tblRsp);
  ASSERT(contLen > 0);

  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;

  tFreeSTableIndexRsp(&tblRsp);
}

void ctgTestRspDBCfg(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  static int32_t idx = 1;

  SDbCfgRsp dbRsp = {0};
  dbRsp.numOfVgroups = ctgTestVgNum;

  int32_t contLen = tSerializeSDbCfgRsp(NULL, 0, &dbRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSDbCfgRsp(pReq, contLen, &dbRsp);
  ASSERT(contLen > 0);

  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;
}

void ctgTestRspQnodeList(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  SQnodeListRsp qlistRsp = {0};
  qlistRsp.qnodeList = taosArrayInit(10, sizeof(SQueryNodeLoad));
  for (int32_t i = 0; i < ctgTestQnodeNum; ++i) {
    SQueryNodeLoad nodeLoad = {0};
    nodeLoad.addr.nodeId = i;

    ASSERT(NULL != taosArrayPush(qlistRsp.qnodeList, &nodeLoad));
  }

  int32_t contLen = tSerializeSQnodeListRsp(NULL, 0, &qlistRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSQnodeListRsp(pReq, contLen, &qlistRsp);
  ASSERT(contLen > 0);

  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;

  tFreeSQnodeListRsp(&qlistRsp);
}

void ctgTestRspUdfInfo(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  SRetrieveFuncRsp funcRsp = {0};
  funcRsp.numOfFuncs = 1;
  funcRsp.pFuncInfos = taosArrayInit(1, sizeof(SFuncInfo));
  funcRsp.pFuncExtraInfos = taosArrayInit(1, sizeof(SFuncExtraInfo));
  SFuncInfo funcInfo = {0};
  TAOS_STRCPY(funcInfo.name, "func1");
  funcInfo.funcType = ctgTestFuncType;

  ASSERT(NULL != taosArrayPush(funcRsp.pFuncInfos, &funcInfo));
  SFuncExtraInfo extraInfo = {0};
  extraInfo.funcVersion = 0;
  extraInfo.funcCreatedTime = taosGetTimestampMs();
  ASSERT(NULL != taosArrayPush(funcRsp.pFuncExtraInfos, &extraInfo));
  
  int32_t contLen = tSerializeSRetrieveFuncRsp(NULL, 0, &funcRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSRetrieveFuncRsp(pReq, contLen, &funcRsp);
  ASSERT(contLen > 0);

  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;

  tFreeSRetrieveFuncRsp(&funcRsp);
}

void ctgTestRspSvrVer(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  SServerVerRsp verRsp = {0};
  TAOS_STRCPY(verRsp.ver, "1.0");

  int32_t contLen = tSerializeSServerVerRsp(NULL, 0, &verRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSServerVerRsp(pReq, contLen, &verRsp);
  ASSERT(contLen > 0);

  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;
}

void ctgTestRspDndeList(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  rpcFreeCont(pMsg->pCont);

  SDnodeListRsp dRsp = {0};
  dRsp.dnodeList = taosArrayInit(1, sizeof(SDNodeAddr));
  ASSERT(dRsp.dnodeList != NULL);
  SDNodeAddr dnodeAddr = {0};
  dnodeAddr.nodeId = 1;
  dnodeAddr.epSet.numOfEps = 1;
  tstrncpy(dnodeAddr.epSet.eps[0].fqdn, "localhost", TSDB_FQDN_LEN);
  dnodeAddr.epSet.eps[0].port = 6030;

  ASSERT(NULL != taosArrayPush(dRsp.dnodeList, &dnodeAddr));

  int32_t contLen = tSerializeSDnodeListRsp(NULL, 0, &dRsp);
  ASSERT(contLen > 0);
  void   *pReq = rpcMallocCont(contLen);
  ASSERT(pReq != NULL);
  contLen = tSerializeSDnodeListRsp(pReq, contLen, &dRsp);
  ASSERT(contLen > 0);

  pRsp->code = 0;
  pRsp->contLen = contLen;
  pRsp->pCont = pReq;

  tFreeSDnodeListRsp(&dRsp);
}

void ctgTestRspAuto(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  switch (pMsg->msgType) {
    case TDMT_MND_USE_DB:
      ctgTestRspDbVgroups(shandle, pEpSet, pMsg, pRsp);
      break;
    case TDMT_VND_TABLE_CFG:
    case TDMT_MND_TABLE_CFG:
      ctgTestRspTableCfg(shandle, pEpSet, pMsg, pRsp);
      break;
    case TDMT_MND_GET_TABLE_INDEX:
      ctgTestRspTableIndex(shandle, pEpSet, pMsg, pRsp);
      break;
    case TDMT_MND_GET_DB_CFG:
      ctgTestRspDBCfg(shandle, pEpSet, pMsg, pRsp);
      break;
    case TDMT_MND_QNODE_LIST:
      ctgTestRspQnodeList(shandle, pEpSet, pMsg, pRsp);
      break;
    case TDMT_MND_RETRIEVE_FUNC:
      ctgTestRspUdfInfo(shandle, pEpSet, pMsg, pRsp);
      break;
    case TDMT_MND_SERVER_VERSION:
      ctgTestRspSvrVer(shandle, pEpSet, pMsg, pRsp);
      break;
    case TDMT_MND_DNODE_LIST:
      ctgTestRspDndeList(shandle, pEpSet, pMsg, pRsp);
      break;
    default:
      break;
  }

  return;
}

int32_t ctgTestRspByIdx(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  switch (ctgTestRspFunc[ctgTestRspIdx]) {
    case CTGT_RSP_VGINFO:
      ASSERT(0 == ctgTestRspDbVgroups(shandle, pEpSet, pMsg, pRsp));
      break;
    case CTGT_RSP_TBMETA:
      ASSERT(0 == ctgTestRspTableMeta(shandle, pEpSet, pMsg, pRsp));
      break;
    case CTGT_RSP_CTBMETA:
      ASSERT(0 == ctgTestRspCTableMeta(shandle, pEpSet, pMsg, pRsp));
      break;
    case CTGT_RSP_STBMETA:
      ASSERT(0 == ctgTestRspSTableMeta(shandle, pEpSet, pMsg, pRsp));
      break;
    case CTGT_RSP_MSTBMETA:
      ASSERT(0 == ctgTestRspMultiSTableMeta(shandle, pEpSet, pMsg, pRsp));
      break;
    case CTGT_RSP_INDEXINFO_E:
      ctgTestRspErrIndexInfo(shandle, pEpSet, pMsg, pRsp);
      break;
    case CTGT_RSP_USERAUTH:
      ctgTestRspUserAuth(shandle, pEpSet, pMsg, pRsp);
      break;
    case CTGT_RSP_TBLCFG:
      ctgTestRspTableCfg(shandle, pEpSet, pMsg, pRsp);
      break;
    case CTGT_RSP_TBMETA_NOT_EXIST:
      ctgTestRspTableMetaNotExist(shandle, pEpSet, pMsg, pRsp);
      break;
    case CTGT_RSP_TBLINDEX:
      ctgTestRspTableIndex(shandle, pEpSet, pMsg, pRsp);
      break;
    case CTGT_RSP_DBCFG:
      ctgTestRspDBCfg(shandle, pEpSet, pMsg, pRsp);
      break;
    case CTGT_RSP_QNODELIST:
      ctgTestRspQnodeList(shandle, pEpSet, pMsg, pRsp);
      break;
    case CTGT_RSP_UDF:
      ctgTestRspUdfInfo(shandle, pEpSet, pMsg, pRsp);
      break;
    case CTGT_RSP_SVRVER:
      ctgTestRspSvrVer(shandle, pEpSet, pMsg, pRsp);
      break;
    case CTGT_RSP_DNODElIST:
      ctgTestRspDndeList(shandle, pEpSet, pMsg, pRsp);
      break;
    default:
      ctgTestRspAuto(shandle, pEpSet, pMsg, pRsp);
      break;
  }

  ctgTestRspIdx++;

  return 0;
}

int32_t ctgTestRspDbVgroupsAndNormalMeta(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  ASSERT(0 == ctgTestRspDbVgroups(shandle, pEpSet, pMsg, pRsp));

  ctgTestSetRspTableMeta();

  return 0;
}

int32_t ctgTestRspDbVgroupsAndChildMeta(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  ASSERT(0 == ctgTestRspDbVgroups(shandle, pEpSet, pMsg, pRsp));

  ctgTestSetRspCTableMeta();

  return 0;
}

int32_t ctgTestRspDbVgroupsAndSuperMeta(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  ASSERT(0 == ctgTestRspDbVgroups(shandle, pEpSet, pMsg, pRsp));

  ctgTestSetRspSTableMeta();

  return 0;
}

int32_t ctgTestRspDbVgroupsAndMultiSuperMeta(void *shandle, SEpSet *pEpSet, SRpcMsg *pMsg, SRpcMsg *pRsp) {
  ASSERT(0 == ctgTestRspDbVgroups(shandle, pEpSet, pMsg, pRsp));

  ctgTestSetRspMultiSTableMeta();

  return 0;
}

void ctgTestSetRspDbVgroups() {
  static Stub stub;
  stub.set(rpcSendRecv, ctgTestRspDbVgroups);
  stub.set(rpcSendRecvWithTimeout, ctgTestRspDbVgroups);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("rpcSendRecv", result);
    any.get_func_addr("rpcSendRecvWithTimeout", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^rpcSendRecv$", result);
    any.get_global_func_addr_dynsym("^rpcSendRecvWithTimeout$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, ctgTestRspDbVgroups);
    }
  }
}

void ctgTestSetRspTableMeta() {
  static Stub stub;
  stub.set(rpcSendRecv, ctgTestRspTableMeta);
  stub.set(rpcSendRecvWithTimeout, ctgTestRspTableMeta);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("rpcSendRecv", result);
    any.get_func_addr("rpcSendRecvWithTimeout", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^rpcSendRecv$", result);
    any.get_global_func_addr_dynsym("^rpcSendRecvWithTimeout$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, ctgTestRspTableMeta);
    }
  }
}

void ctgTestSetRspCTableMeta() {
  static Stub stub;
  stub.set(rpcSendRecv, ctgTestRspCTableMeta);
  stub.set(rpcSendRecvWithTimeout, ctgTestRspCTableMeta);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("rpcSendRecv", result);
    any.get_func_addr("rpcSendRecvWithTimeout", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^rpcSendRecv$", result);
    any.get_global_func_addr_dynsym("^rpcSendRecvWithTimeout$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, ctgTestRspCTableMeta);
    }
  }
}

void ctgTestSetRspSTableMeta() {
  static Stub stub;
  stub.set(rpcSendRecv, ctgTestRspSTableMeta);
  stub.set(rpcSendRecvWithTimeout, ctgTestRspSTableMeta);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("rpcSendRecv", result);
    any.get_func_addr("rpcSendRecvWithTimeout", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^rpcSendRecv$", result);
    any.get_global_func_addr_dynsym("^rpcSendRecvWithTimeout$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, ctgTestRspSTableMeta);
    }
  }
}

void ctgTestSetRspMultiSTableMeta() {
  static Stub stub;
  stub.set(rpcSendRecv, ctgTestRspMultiSTableMeta);
  stub.set(rpcSendRecvWithTimeout, ctgTestRspMultiSTableMeta);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("rpcSendRecv", result);
    any.get_func_addr("rpcSendRecvWithTimeout", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^rpcSendRecv$", result);
    any.get_global_func_addr_dynsym("^rpcSendRecvWithTimeout$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, ctgTestRspMultiSTableMeta);
    }
  }
}

void ctgTestSetRspByIdx() {
  static Stub stub;
  stub.set(rpcSendRecv, ctgTestRspByIdx);
  stub.set(rpcSendRecvWithTimeout, ctgTestRspByIdx);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("rpcSendRecv", result);
    any.get_func_addr("rpcSendRecvWithTimeout", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^rpcSendRecv$", result);
    any.get_global_func_addr_dynsym("^rpcSendRecvWithTimeout$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, ctgTestRspByIdx);
    }
  }
}

void ctgTestSetRspDbVgroupsAndNormalMeta() {
  static Stub stub;
  stub.set(rpcSendRecv, ctgTestRspDbVgroupsAndNormalMeta);
  stub.set(rpcSendRecvWithTimeout, ctgTestRspDbVgroupsAndNormalMeta);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("rpcSendRecv", result);
    any.get_func_addr("rpcSendRecvWithTimeout", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^rpcSendRecv$", result);
    any.get_global_func_addr_dynsym("^rpcSendRecvWithTimeout$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, ctgTestRspDbVgroupsAndNormalMeta);
    }
  }
}

void ctgTestSetRspDbVgroupsAndChildMeta() {
  static Stub stub;
  stub.set(rpcSendRecv, ctgTestRspDbVgroupsAndChildMeta);
  stub.set(rpcSendRecvWithTimeout, ctgTestRspDbVgroupsAndChildMeta);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("rpcSendRecv", result);
    any.get_func_addr("rpcSendRecvWithTimeout", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^rpcSendRecv$", result);
    any.get_global_func_addr_dynsym("^rpcSendRecvWithTimeout$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, ctgTestRspDbVgroupsAndChildMeta);
    }
  }
}

void ctgTestSetRspDbVgroupsAndSuperMeta() {
  static Stub stub;
  stub.set(rpcSendRecv, ctgTestRspDbVgroupsAndSuperMeta);
  stub.set(rpcSendRecvWithTimeout, ctgTestRspDbVgroupsAndSuperMeta);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("rpcSendRecv", result);
    any.get_func_addr("rpcSendRecvWithTimeout", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^rpcSendRecv$", result);
    any.get_global_func_addr_dynsym("^rpcSendRecvWithTimeout$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, ctgTestRspDbVgroupsAndSuperMeta);
    }
  }
}

void ctgTestSetRspDbVgroupsAndMultiSuperMeta() {
  static Stub stub;
  stub.set(rpcSendRecv, ctgTestRspDbVgroupsAndMultiSuperMeta);
  stub.set(rpcSendRecvWithTimeout, ctgTestRspDbVgroupsAndMultiSuperMeta);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("rpcSendRecv", result);
    any.get_func_addr("rpcSendRecvWithTimeout", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^rpcSendRecv$", result);
    any.get_global_func_addr_dynsym("^rpcSendRecvWithTimeout$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, ctgTestRspDbVgroupsAndMultiSuperMeta);
    }
  }
}

}  // namespace

void *ctgTestGetDbVgroupThread(void *param) {
  struct SCatalog  *pCtg = (struct SCatalog *)param;
  int32_t           code = 0;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SArray           *vgList = NULL;
  int32_t           n = 0;

  while (!ctgTestShouldStop()) {
    code = catalogGetDBVgList(pCtg, mockPointer, ctgTestDbname, &vgList);
    if (code) {
      (void)printf("code:%x\n", code);
      TD_ALWAYS_ASSERT(0);
    }

    if (vgList) {
      taosArrayDestroy(vgList);
    }

    if (ctgTestEnableSleep) {
      taosUsleep(taosRand() % 5);
    }
    if (++n % ctgTestPrintNum == 0) {
      (void)printf("Get:%d\n", n);
    }
  }

  return NULL;
}

void *ctgTestSetSameDbVgroupThread(void *param) {
  struct SCatalog *pCtg = (struct SCatalog *)param;
  int32_t          code = 0;
  SDBVgInfo       *dbVgroup = NULL;
  int32_t          n = 0;

  while (!ctgTestShouldStop()) {
    ctgTestBuildDBVgroup(&dbVgroup);
    code = catalogUpdateDBVgInfo(pCtg, ctgTestDbname, ctgTestDbId, dbVgroup);
    if (code) {
      TD_ALWAYS_ASSERT(0);
    }

    if (ctgTestEnableSleep) {
      taosUsleep(taosRand() % 5);
    }
    if (++n % ctgTestPrintNum == 0) {
      (void)printf("Set:%d\n", n);
    }
  }

  return NULL;
}

void *ctgTestSetDiffDbVgroupThread(void *param) {
  struct SCatalog *pCtg = (struct SCatalog *)param;
  int32_t          code = 0;
  SDBVgInfo       *dbVgroup = NULL;
  int32_t          n = 0;

  while (!ctgTestShouldStop()) {
    ctgTestBuildDBVgroup(&dbVgroup);
    code = catalogUpdateDBVgInfo(pCtg, ctgTestDbname, ctgTestDbId++, dbVgroup);
    if (code) {
      TD_ALWAYS_ASSERT(0);
    }

    if (ctgTestEnableSleep) {
      taosUsleep(taosRand() % 5);
    }
    if (++n % ctgTestPrintNum == 0) {
      (void)printf("Set:%d\n", n);
    }
  }

  return NULL;
}

void *ctgTestGetCtableMetaThread(void *param) {
  struct SCatalog *pCtg = (struct SCatalog *)param;
  int32_t          code = 0;
  int32_t          n = 0;
  STableMeta      *tbMeta = NULL;

  SName cn = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(cn.dbname, "db1");
  TAOS_STRCPY(cn.tname, ctgTestCTablename);

  SCtgTbMetaCtx ctx = {0};
  ctx.pName = &cn;
  ctx.flag = CTG_FLAG_UNKNOWN_STB;

  while (!ctgTestShouldStop()) {
    code = ctgReadTbMetaFromCache(pCtg, &ctx, &tbMeta);
    if (code || NULL == tbMeta) {
      TD_ALWAYS_ASSERT(0);
    }

    taosMemoryFreeClear(tbMeta);

    if (ctgTestEnableSleep) {
      taosUsleep(taosRand() % 5);
    }

    if (++n % ctgTestPrintNum == 0) {
      (void)printf("Get:%d\n", n);
    }
  }

  return NULL;
}

void *ctgTestSetCtableMetaThread(void *param) {
  struct SCatalog  *pCtg = (struct SCatalog *)param;
  int32_t           code = 0;
  SDBVgInfo         dbVgroup = {0};
  int32_t           n = 0;
  STableMetaOutput *output = NULL;

  SCtgCacheOperation operation = {0};

  operation.opId = CTG_OP_UPDATE_TB_META;

  while (!ctgTestShouldStop()) {
    output = (STableMetaOutput *)taosMemoryMalloc(sizeof(STableMetaOutput));
    ASSERT(NULL != output);
    ctgTestBuildCTableMetaOutput(output);

    SCtgUpdateTbMetaMsg *msg = (SCtgUpdateTbMetaMsg *)taosMemoryMalloc(sizeof(SCtgUpdateTbMetaMsg));
    ASSERT(NULL != msg);
    msg->pCtg = pCtg;
    msg->pMeta = output;
    operation.data = msg;

    code = ctgOpUpdateTbMeta(&operation);
    if (code) {
      TD_ALWAYS_ASSERT(0);
    }

    if (ctgTestEnableSleep) {
      taosUsleep(taosRand() % 5);
    }
    if (++n % ctgTestPrintNum == 0) {
      (void)printf("Set:%d\n", n);
    }
  }

  return NULL;
}

void ctgTestFetchRows(TAOS_RES *result, int32_t *rows) {
  TAOS_ROW    row;
  int         num_fields = taos_num_fields(result);
  TAOS_FIELD *fields = taos_fetch_fields(result);
  char        temp[256];

  // fetch the records row by row
  while ((row = taos_fetch_row(result))) {
    (*rows)++;
    TAOS_MEMSET(temp, 0, sizeof(temp));
    (void)taos_print_row(temp, row, fields, num_fields);
    (void)printf("\t[%s]\n", temp);
  }
}

void ctgTestExecQuery(TAOS *taos, char *sql, bool fetch, int32_t *rows) {
  TAOS_RES *result = taos_query(taos, sql);
  ASSERT(NULL != result);
  int       code = taos_errno(result);
  ASSERT_EQ(code, 0);

  if (fetch) {
    ctgTestFetchRows(result, rows);
  }

  taos_free_result(result);
}

TEST(tableMeta, normalTable) {
  struct SCatalog  *pCtg = NULL;
  SVgroupInfo       vgInfo = {0};
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;

  ctgTestInitLogFile();

  ctgTestSetRspDbVgroups();

  initQueryModuleMsgHandle();

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);

  code = catalogGetTableHashVgroup(pCtg, mockPointer, &n, &vgInfo);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(vgInfo.vgId, 8);
  ASSERT_EQ(vgInfo.epSet.numOfEps, 3);

  while (true) {
    uint64_t n = 0;
    ASSERT(0 == ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n));
    if (n != 1) {
      taosMsleep(50);
    } else {
      break;
    }
  }

  TAOS_MEMSET(&vgInfo, 0, sizeof(vgInfo));
  bool exists = false;
  code = catalogGetCachedTableHashVgroup(pCtg, &n, &vgInfo, &exists);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(vgInfo.vgId, 8);
  ASSERT_EQ(vgInfo.epSet.numOfEps, 3);
  ASSERT_EQ(exists, true);

  ctgTestSetRspTableMeta();

  STableMeta *tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 8);
  ASSERT_EQ(tableMeta->tableType, TSDB_NORMAL_TABLE);
  ASSERT_EQ(tableMeta->uid, ctgTestNormalTblUid - 1);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, 0);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

  taosMemoryFree(tableMeta);

  while (true) {
    uint32_t n = ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM);
    if (0 == n) {
      taosMsleep(50);
    } else {
      break;
    }
  }

  tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 8);
  ASSERT_EQ(tableMeta->tableType, TSDB_NORMAL_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, 0);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

  taosMemoryFree(tableMeta);

  tableMeta = NULL;
  code = catalogGetCachedTableMeta(pCtg, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 8);
  ASSERT_EQ(tableMeta->tableType, TSDB_NORMAL_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, 0);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

  taosMemoryFree(tableMeta);

  ctgTestWaitExpiredMeta(pCtg, 1, 0);

  catalogDestroy();
}

TEST(tableMeta, childTableCase) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};

  ctgTestInitLogFile();

  ctgTestSetRspDbVgroupsAndChildMeta();

  initQueryModuleMsgHandle();

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);
  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestCTablename);

  STableMeta *tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 9);
  ASSERT_EQ(tableMeta->tableType, TSDB_CHILD_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

  taosMemoryFree(tableMeta);

  while (true) {
    uint32_t n = ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM);
    if (0 == n) {
      taosMsleep(50);
    } else {
      break;
    }
  }

  tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 9);
  ASSERT_EQ(tableMeta->tableType, TSDB_CHILD_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

  taosMemoryFreeClear(tableMeta);

  TAOS_STRCPY(n.tname, ctgTestSTablename);
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 0);
  ASSERT_EQ(tableMeta->tableType, TSDB_SUPER_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

  taosMemoryFree(tableMeta);

  ctgTestWaitExpiredMeta(pCtg, 1, 1);

  catalogDestroy();
}

TEST(tableMeta, superTableCase) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};

  ctgTestSetRspDbVgroupsAndSuperMeta();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);
  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestSTablename);

  STableMeta *tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 0);
  ASSERT_EQ(tableMeta->tableType, TSDB_SUPER_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->uid, ctgTestSuid);
  ASSERT_EQ(tableMeta->suid, ctgTestSuid);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

  taosMemoryFree(tableMeta);

  while (true) {
    uint32_t n = ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM);
    if (0 == n) {
      taosMsleep(50);
    } else {
      break;
    }
  }

  tableMeta = NULL;
  code = catalogGetCachedSTableMeta(pCtg, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 0);
  ASSERT_EQ(tableMeta->tableType, TSDB_SUPER_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->uid, ctgTestSuid);
  ASSERT_EQ(tableMeta->suid, ctgTestSuid);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);
  taosMemoryFree(tableMeta);

  ctgTestSetRspCTableMeta();

  tableMeta = NULL;

  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestCTablename);
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 9);
  ASSERT_EQ(tableMeta->tableType, TSDB_CHILD_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

  taosMemoryFree(tableMeta);

  while (true) {
    uint32_t n = ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM);
    if (2 != n) {
      taosMsleep(50);
    } else {
      break;
    }
  }

  tableMeta = NULL;
  code = catalogRefreshGetTableMeta(pCtg, mockPointer, &n, &tableMeta, 0);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 9);
  ASSERT_EQ(tableMeta->tableType, TSDB_CHILD_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

  taosMemoryFree(tableMeta);

  ctgTestWaitExpiredMeta(pCtg, 1, 1);

  catalogDestroy();
}

TEST(tableMeta, rmStbMeta) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};

  ctgTestInitLogFile();

  ctgTestSetRspDbVgroupsAndSuperMeta();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);
  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestSTablename);

  STableMeta *tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 0);
  ASSERT_EQ(tableMeta->tableType, TSDB_SUPER_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->uid, ctgTestSuid);
  ASSERT_EQ(tableMeta->suid, ctgTestSuid);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

  taosMemoryFree(tableMeta);

  while (true) {
    uint32_t n = ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM);
    if (0 == n) {
      taosMsleep(50);
    } else {
      break;
    }
  }

  code = catalogRemoveStbMeta(pCtg, "1.db1", ctgTestDbId, ctgTestSTablename, ctgTestSuid);
  ASSERT_EQ(code, 0);

  while (true) {
    int32_t n = ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM);
    int32_t m = ctgdGetClusterCacheNum(pCtg, CTG_DBG_STB_RENT_NUM);
    if (n || m) {
      taosMsleep(50);
    } else {
      break;
    }
  }

  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_DB_NUM), 1);
  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM), 0);
  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_STB_NUM), 0);
  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_DB_RENT_NUM), 1);
  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_STB_RENT_NUM), 0);

  catalogDestroy();
}

TEST(tableMeta, updateStbMeta) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};

  ctgTestInitLogFile();

  ctgTestSetRspDbVgroupsAndSuperMeta();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);
  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestSTablename);

  STableMeta *tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 0);
  ASSERT_EQ(tableMeta->tableType, TSDB_SUPER_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->uid, ctgTestSuid);
  ASSERT_EQ(tableMeta->suid, ctgTestSuid);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

  while (true) {
    uint32_t n = ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM);
    if (0 == n) {
      taosMsleep(50);
    } else {
      break;
    }
  }

  taosMemoryFreeClear(tableMeta);

  STableMetaRsp rsp = {0};
  ctgTestBuildSTableMetaRsp(&rsp);

  rsp.numOfTags = -1;
  EXPECT_NE(catalogUpdateTableMeta(pCtg, &rsp), TSDB_CODE_SUCCESS);
  EXPECT_NE(catalogAsyncUpdateTableMeta(pCtg, &rsp), TSDB_CODE_SUCCESS);
  STableMeta *cachedMeta = NULL;
  ASSERT_EQ(catalogGetCachedTableMeta(pCtg, &n, &cachedMeta), TSDB_CODE_SUCCESS);
  ASSERT_NE(cachedMeta, nullptr);
  EXPECT_EQ(cachedMeta->sversion, ctgTestSVersion);
  EXPECT_EQ(cachedMeta->tableInfo.numOfTags, ctgTestTagNum);
  taosMemoryFreeClear(cachedMeta);
  rsp.numOfTags = ctgTestTagNum;

  code = catalogUpdateTableMeta(pCtg, &rsp);
  ASSERT_EQ(code, 0);
  code = catalogAsyncUpdateTableMeta(pCtg, &rsp);
  ASSERT_EQ(code, 0);
  taosMemoryFreeClear(rsp.pSchemas);

  while (true) {
    uint64_t n = 0;
    ASSERT(0 == ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n));
    if (n < 3) {
      taosMsleep(50);
    } else {
      break;
    }
  }

  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_DB_NUM), 1);
  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM), 1);
  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_STB_NUM), 1);
  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_DB_RENT_NUM), 1);
  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_STB_RENT_NUM), 1);

  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 0);
  ASSERT_EQ(tableMeta->tableType, TSDB_SUPER_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion + 1);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion + 1);
  ASSERT_EQ(tableMeta->uid, ctgTestSuid);
  ASSERT_EQ(tableMeta->suid, ctgTestSuid);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1 + 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

  taosMemoryFreeClear(tableMeta);

  catalogDestroy();
}

TEST(getIndexInfo, notExists) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};
  SArray           *vgList = NULL;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_INDEXINFO_E;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SIndexInfo info;
  code = catalogGetIndexMeta(pCtg, mockPointer, "index1", &info);
  ASSERT_TRUE(code != 0);

  catalogDestroy();
}

TEST(refreshGetMeta, normal2normal) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};
  SArray           *vgList = NULL;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_VGINFO;
  ctgTestRspFunc[1] = CTGT_RSP_TBMETA;
  ctgTestRspFunc[2] = CTGT_RSP_TBMETA;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);

  code = catalogGetTableHashVgroup(pCtg, mockPointer, &n, &vgInfo);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(vgInfo.vgId, 8);
  ASSERT_EQ(vgInfo.epSet.numOfEps, 3);

  while (true) {
    uint64_t n = 0;
    ASSERT(0 == ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n));
    if (n > 0) {
      break;
    }
    taosMsleep(50);
  }

  STableMeta *tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 8);
  ASSERT_EQ(tableMeta->tableType, TSDB_NORMAL_TABLE);
  ASSERT_EQ(tableMeta->uid, ctgTestNormalTblUid - 1);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, 0);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);
  taosMemoryFreeClear(tableMeta);

  while (0 == ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM)) {
    taosMsleep(50);
  }

  code = catalogRefreshGetTableMeta(pCtg, mockPointer, &n, &tableMeta, 0);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 8);
  ASSERT_EQ(tableMeta->tableType, TSDB_NORMAL_TABLE);
  ASSERT_EQ(tableMeta->uid, ctgTestNormalTblUid - 1);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, 0);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);
  taosMemoryFreeClear(tableMeta);

  catalogDestroy();
}

TEST(refreshGetMeta, normal2notexist) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};
  SArray           *vgList = NULL;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_VGINFO;
  ctgTestRspFunc[1] = CTGT_RSP_TBMETA;
  ctgTestRspFunc[2] = CTGT_RSP_TBMETA_NOT_EXIST;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);

  code = catalogGetTableHashVgroup(pCtg, mockPointer, &n, &vgInfo);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(vgInfo.vgId, 8);
  ASSERT_EQ(vgInfo.epSet.numOfEps, 3);

  while (true) {
    uint64_t n = 0;
    ASSERT(0 == ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n));
    if (n > 0) {
      break;
    }
    taosMsleep(50);
  }

  STableMeta *tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 8);
  ASSERT_EQ(tableMeta->tableType, TSDB_NORMAL_TABLE);
  ASSERT_EQ(tableMeta->uid, ctgTestNormalTblUid - 1);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, 0);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);
  taosMemoryFreeClear(tableMeta);

  while (0 == ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM)) {
    taosMsleep(50);
  }

  code = catalogRefreshGetTableMeta(pCtg, mockPointer, &n, &tableMeta, 0);
  ASSERT_EQ(code, CTG_ERR_CODE_TABLE_NOT_EXIST);
  ASSERT_TRUE(tableMeta == NULL);

  catalogDestroy();
}

TEST(refreshGetMeta, normal2child) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};
  SArray           *vgList = NULL;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_VGINFO;
  ctgTestRspFunc[1] = CTGT_RSP_TBMETA;
  ctgTestRspFunc[2] = CTGT_RSP_CTBMETA;
  ctgTestRspFunc[3] = CTGT_RSP_STBMETA;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);
  ctgTestCurrentCTableName = ctgTestTablename;
  ctgTestCurrentSTableName = ctgTestSTablename;

  code = catalogGetTableHashVgroup(pCtg, mockPointer, &n, &vgInfo);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(vgInfo.vgId, 8);
  ASSERT_EQ(vgInfo.epSet.numOfEps, 3);

  while (true) {
    uint64_t n = 0;
    ASSERT(0 == ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n));
    if (n > 0) {
      break;
    }
    taosMsleep(50);
  }

  STableMeta *tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 8);
  ASSERT_EQ(tableMeta->tableType, TSDB_NORMAL_TABLE);
  ASSERT_EQ(tableMeta->uid, ctgTestNormalTblUid - 1);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, 0);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);
  taosMemoryFreeClear(tableMeta);

  while (0 == ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM)) {
    taosMsleep(50);
  }

  code = catalogRefreshGetTableMeta(pCtg, mockPointer, &n, &tableMeta, 0);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 9);
  ASSERT_EQ(tableMeta->tableType, TSDB_CHILD_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);
  taosMemoryFreeClear(tableMeta);

  catalogDestroy();
  ctgTestCurrentCTableName = NULL;
  ctgTestCurrentSTableName = NULL;
}

TEST(refreshGetMeta, stable2child) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};
  SArray           *vgList = NULL;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_VGINFO;
  ctgTestRspFunc[1] = CTGT_RSP_STBMETA;
  ctgTestRspFunc[2] = CTGT_RSP_STBMETA;
  ctgTestRspFunc[3] = CTGT_RSP_CTBMETA;
  ctgTestRspFunc[4] = CTGT_RSP_STBMETA;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);
  ctgTestCurrentSTableName = ctgTestTablename;
  ctgTestCurrentCTableName = ctgTestTablename;

  code = catalogGetTableHashVgroup(pCtg, mockPointer, &n, &vgInfo);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(vgInfo.vgId, 8);
  ASSERT_EQ(vgInfo.epSet.numOfEps, 3);

  while (true) {
    uint64_t n = 0;
    ASSERT(0 == ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n));
    if (n > 0) {
      break;
    }
    taosMsleep(50);
  }

  STableMeta *tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 0);
  ASSERT_EQ(tableMeta->tableType, TSDB_SUPER_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->uid, ctgTestSuid);
  ASSERT_EQ(tableMeta->suid, ctgTestSuid);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);
  taosMemoryFreeClear(tableMeta);

  while (0 == ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM)) {
    taosMsleep(50);
  }

  ctgTestCurrentSTableName = ctgTestSTablename;
  code = catalogRefreshGetTableMeta(pCtg, mockPointer, &n, &tableMeta, 0);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 9);
  ASSERT_EQ(tableMeta->tableType, TSDB_CHILD_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);
  taosMemoryFreeClear(tableMeta);

  catalogDestroy();
  ctgTestCurrentCTableName = NULL;
  ctgTestCurrentSTableName = NULL;
}

TEST(refreshGetMeta, stable2stable) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};
  SArray           *vgList = NULL;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_VGINFO;
  ctgTestRspFunc[1] = CTGT_RSP_STBMETA;
  ctgTestRspFunc[2] = CTGT_RSP_STBMETA;
  ctgTestRspFunc[3] = CTGT_RSP_STBMETA;
  ctgTestRspFunc[4] = CTGT_RSP_STBMETA;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);
  ctgTestCurrentSTableName = ctgTestTablename;

  code = catalogGetTableHashVgroup(pCtg, mockPointer, &n, &vgInfo);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(vgInfo.vgId, 8);
  ASSERT_EQ(vgInfo.epSet.numOfEps, 3);

  while (true) {
    uint64_t n = 0;
    ASSERT(0 == ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n));
    if (n > 0) {
      break;
    }
    taosMsleep(50);
  }

  STableMeta *tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 0);
  ASSERT_EQ(tableMeta->tableType, TSDB_SUPER_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->uid, ctgTestSuid);
  ASSERT_EQ(tableMeta->suid, ctgTestSuid);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);
  taosMemoryFreeClear(tableMeta);

  while (0 == ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM)) {
    taosMsleep(50);
  }

  code = catalogRefreshGetTableMeta(pCtg, mockPointer, &n, &tableMeta, 0);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 0);
  ASSERT_EQ(tableMeta->tableType, TSDB_SUPER_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->uid, ctgTestSuid);
  ASSERT_EQ(tableMeta->suid, ctgTestSuid);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);
  taosMemoryFreeClear(tableMeta);

  catalogDestroy();
  ctgTestCurrentCTableName = NULL;
  ctgTestCurrentSTableName = NULL;
}

TEST(refreshGetMeta, child2stable) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};
  SArray           *vgList = NULL;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_VGINFO;
  ctgTestRspFunc[1] = CTGT_RSP_CTBMETA;
  ctgTestRspFunc[2] = CTGT_RSP_STBMETA;
  ctgTestRspFunc[3] = CTGT_RSP_STBMETA;
  ctgTestRspFunc[4] = CTGT_RSP_STBMETA;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);
  ctgTestCurrentCTableName = ctgTestTablename;
  ctgTestCurrentSTableName = ctgTestSTablename;

  code = catalogGetTableHashVgroup(pCtg, mockPointer, &n, &vgInfo);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(vgInfo.vgId, 8);
  ASSERT_EQ(vgInfo.epSet.numOfEps, 3);

  while (true) {
    uint64_t n = 0;
    ASSERT(0 == ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n));
    if (n > 0) {
      break;
    }
    taosMsleep(50);
  }

  STableMeta *tableMeta = NULL;
  code = catalogGetTableMeta(pCtg, mockPointer, &n, &tableMeta);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 9);
  ASSERT_EQ(tableMeta->tableType, TSDB_CHILD_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);
  taosMemoryFreeClear(tableMeta);

  while (2 != ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM)) {
    taosMsleep(50);
  }

  ctgTestCurrentSTableName = ctgTestTablename;
  code = catalogRefreshGetTableMeta(pCtg, mockPointer, &n, &tableMeta, 0);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(tableMeta->vgId, 0);
  ASSERT_EQ(tableMeta->tableType, TSDB_SUPER_TABLE);
  ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
  ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
  ASSERT_EQ(tableMeta->uid, ctgTestSuid);
  ASSERT_EQ(tableMeta->suid, ctgTestSuid);
  ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
  ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
  ASSERT_EQ(tableMeta->tableInfo.precision, 1);
  ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);
  taosMemoryFreeClear(tableMeta);

  catalogDestroy();
  ctgTestCurrentCTableName = NULL;
  ctgTestCurrentSTableName = NULL;
}

TEST(tableDistVgroup, normalTable) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo      *vgInfo = NULL;
  SArray           *vgList = NULL;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_VGINFO;
  ctgTestRspFunc[1] = CTGT_RSP_TBMETA;
  ctgTestRspFunc[2] = CTGT_RSP_VGINFO;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);

  code = catalogGetTableDistVgInfo(pCtg, mockPointer, &n, &vgList);
  ASSERT_TRUE(code != 0);

  catalogDestroy();
}

TEST(tableDistVgroup, childTableCase) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo      *vgInfo = NULL;
  SArray           *vgList = NULL;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_VGINFO;
  ctgTestRspFunc[1] = CTGT_RSP_CTBMETA;
  ctgTestRspFunc[2] = CTGT_RSP_STBMETA;
  ctgTestRspFunc[3] = CTGT_RSP_VGINFO;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestCTablename);

  code = catalogGetTableDistVgInfo(pCtg, mockPointer, &n, &vgList);
  ASSERT_TRUE(code != 0);

  catalogDestroy();
}

TEST(tableDistVgroup, superTableCase) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo      *vgInfo = NULL;
  SArray           *vgList = NULL;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_VGINFO;
  ctgTestRspFunc[1] = CTGT_RSP_STBMETA;
  ctgTestRspFunc[2] = CTGT_RSP_STBMETA;
  ctgTestRspFunc[3] = CTGT_RSP_VGINFO;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);
  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestSTablename);

  code = catalogGetTableDistVgInfo(pCtg, mockPointer, &n, &vgList);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(taosArrayGetSize((const SArray *)vgList), 10);
  vgInfo = (SVgroupInfo *)taosArrayGet(vgList, 0);
  ASSERT_EQ(vgInfo->vgId, 1);
  ASSERT_EQ(vgInfo->epSet.numOfEps, 1);
  vgInfo = (SVgroupInfo *)taosArrayGet(vgList, 1);
  ASSERT_EQ(vgInfo->vgId, 2);
  ASSERT_EQ(vgInfo->epSet.numOfEps, 2);
  vgInfo = (SVgroupInfo *)taosArrayGet(vgList, 2);
  ASSERT_EQ(vgInfo->vgId, 3);
  ASSERT_EQ(vgInfo->epSet.numOfEps, 3);

  taosArrayDestroy(vgList);

  catalogDestroy();
}

TEST(dbVgroup, getSetDbVgroupCase) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};
  SVgroupInfo      *pvgInfo = NULL;
  SDBVgInfo        *dbVgroup = NULL;
  SArray           *vgList = NULL;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_VGINFO;
  ctgTestRspFunc[1] = CTGT_RSP_TBMETA;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);

  code = catalogGetDBVgList(pCtg, mockPointer, ctgTestDbname, &vgList);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(taosArrayGetSize((const SArray *)vgList), ctgTestVgNum);

  taosArrayDestroy(vgList);

  while (true) {
    uint64_t n = 0;
    ASSERT(0 == ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n));
    if (n > 0) {
      break;
    }
    taosMsleep(50);
  }

  code = catalogGetTableHashVgroup(pCtg, mockPointer, &n, &vgInfo);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(vgInfo.vgId, 8);
  ASSERT_EQ(vgInfo.epSet.numOfEps, 3);

  code = catalogGetTableDistVgInfo(pCtg, mockPointer, &n, &vgList);
  ASSERT_TRUE(code != 0);

  int32_t dbVer = 0;
  int64_t dbId = 0;
  int32_t tbNum = 0;
  int64_t stateTs = 0;
  code = catalogGetDBVgVersion(pCtg, ctgTestDbname, &dbVer, &dbId, &tbNum, &stateTs);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(dbVer, ctgTestVgVersion);
  ASSERT_EQ(dbId, ctgTestDbId);
  ASSERT_EQ(tbNum, ctgTestVgNum / 2);

  ctgTestBuildDBVgroup(&dbVgroup);
  code = catalogUpdateDBVgInfo(pCtg, ctgTestDbname, ctgTestDbId, dbVgroup);
  ASSERT_EQ(code, 0);

  while (true) {
    uint64_t n = 0;
    ASSERT(0 == ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n));
    if (n != 3) {
      taosMsleep(50);
    } else {
      break;
    }
  }

  code = catalogGetTableHashVgroup(pCtg, mockPointer, &n, &vgInfo);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(vgInfo.vgId, 7);
  ASSERT_EQ(vgInfo.epSet.numOfEps, 2);

  code = catalogGetTableDistVgInfo(pCtg, mockPointer, &n, &vgList);
  ASSERT_TRUE(code != 0);

  catalogDestroy();
}

TEST(multiThread, getSetRmSameDbVgroup) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};
  SVgroupInfo      *pvgInfo = NULL;
  SDBVgInfo         dbVgroup = {0};
  SArray           *vgList = NULL;
  ctgTestResetStop();

  ctgTestInitLogFile();

  ctgTestSetRspDbVgroups();

  initQueryModuleMsgHandle();

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);

  TdThreadAttr thattr;
  (void)taosThreadAttrInit(&thattr);

  TdThread thread1, thread2;
  (void)taosThreadCreate(&(thread1), &thattr, ctgTestSetSameDbVgroupThread, pCtg);

  taosSsleep(1);
  (void)taosThreadCreate(&(thread2), &thattr, ctgTestGetDbVgroupThread, pCtg);

  while (true) {
    if (ctgTestDeadLoop) {
      taosSsleep(1);
    } else {
      taosSsleep(ctgTestMTRunSec);
      break;
    }
  }

  ctgTestRequestStop();
  (void)taosThreadJoin(thread1, NULL);
  (void)taosThreadJoin(thread2, NULL);
  (void)taosThreadAttrDestroy(&thattr);

  catalogDestroy();
}

TEST(multiThread, getSetRmDiffDbVgroup) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};
  SVgroupInfo      *pvgInfo = NULL;
  SDBVgInfo         dbVgroup = {0};
  SArray           *vgList = NULL;
  ctgTestResetStop();

  ctgTestInitLogFile();

  ctgTestSetRspDbVgroups();

  initQueryModuleMsgHandle();

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);

  TdThreadAttr thattr;
  (void)taosThreadAttrInit(&thattr);

  TdThread thread1, thread2;
  (void)taosThreadCreate(&(thread1), &thattr, ctgTestSetDiffDbVgroupThread, pCtg);

  taosSsleep(1);
  (void)taosThreadCreate(&(thread2), &thattr, ctgTestGetDbVgroupThread, pCtg);

  while (true) {
    if (ctgTestDeadLoop) {
      taosSsleep(1);
    } else {
      taosSsleep(ctgTestMTRunSec);
      break;
    }
  }

  ctgTestRequestStop();
  (void)taosThreadJoin(thread1, NULL);
  (void)taosThreadJoin(thread2, NULL);
  (void)taosThreadAttrDestroy(&thattr);

  catalogDestroy();
}

TEST(multiThread, ctableMeta) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};
  SVgroupInfo      *pvgInfo = NULL;
  SDBVgInfo         dbVgroup = {0};
  SArray           *vgList = NULL;
  ctgTestResetStop();

  ctgTestInitLogFile();

  ctgTestSetRspDbVgroupsAndChildMeta();

  initQueryModuleMsgHandle();

  // sendCreateDbMsg(pConn->pTransporter, &pConn->pAppInfo->mgmtEp.epSet);

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);

  TdThreadAttr thattr;
  (void)taosThreadAttrInit(&thattr);

  TdThread thread1, thread2;
  (void)taosThreadCreate(&(thread1), &thattr, ctgTestSetCtableMetaThread, pCtg);
  taosSsleep(1);
  (void)taosThreadCreate(&(thread2), &thattr, ctgTestGetCtableMetaThread, pCtg);

  while (true) {
    if (ctgTestDeadLoop) {
      taosSsleep(1);
    } else {
      taosSsleep(ctgTestMTRunSec);
      break;
    }
  }

  ctgTestRequestStop();
  (void)taosThreadJoin(thread1, NULL);
  (void)taosThreadJoin(thread2, NULL);
  (void)taosThreadAttrDestroy(&thattr);

  catalogDestroy();
}

uint64_t ctgTestRentDbIdForSlot(uint32_t slotNum, uint32_t slotIdx) {
  return (uint64_t)slotNum + slotIdx;
}

bool ctgTestDbRentResultHasId(SDbCacheInfo *dbs, uint32_t num, uint64_t dbId) {
  for (uint32_t i = 0; i < num; ++i) {
    if (dbs[i].dbId == dbId) {
      return true;
    }
  }

  return false;
}

TEST(rentTest, slotRotation) {
  struct SCatalog *pCtg = NULL;

  ctgTestInitLogFile();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  uint32_t slotNum = pCtg->dbRent.slotNum;
  ASSERT_GT(slotNum, 0);

  bool *seen = (bool *)taosMemoryCalloc(slotNum, sizeof(bool));
  ASSERT(NULL != seen);

  for (uint32_t i = 0; i < slotNum; ++i) {
    SDbCacheInfo db = {0};
    db.dbId = (int64_t)ctgTestRentDbIdForSlot(slotNum, i);
    db.vgVersion = (int32_t)i;
    db.cfgVersion = -1;
    db.tsmaVersion = -1;
    (void)snprintf(db.dbFName, sizeof(db.dbFName), "1.rent_slot_%u", i);

    code = ctgMetaRentAdd(&pCtg->dbRent, &db, db.dbId, sizeof(SDbCacheInfo));
    ASSERT_EQ(code, 0);
  }

  ASSERT_EQ(ctgdGetClusterCacheNum(pCtg, CTG_DBG_DB_RENT_NUM), slotNum);

  for (uint32_t i = 0; i < slotNum; ++i) {
    SDbCacheInfo *dbs = NULL;
    uint32_t      num = 0;

    atomic_store_64(&pCtg->dbRent.lastReadMsec, 0);
    code = catalogGetExpiredDBs(pCtg, &dbs, &num);
    ASSERT_EQ(code, 0);

    for (uint32_t n = 0; n < num; ++n) {
      seen[dbs[n].dbId % slotNum] = true;
    }

    taosMemoryFree(dbs);
  }

  for (uint32_t i = 0; i < slotNum; ++i) {
    ASSERT_EQ(seen[i], true);
  }

  taosMemoryFree(seen);
  catalogDestroy();
}

TEST(rentTest, readThrottle) {
  struct SCatalog *pCtg = NULL;

  ctgTestInitLogFile();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  uint32_t slotNum = pCtg->dbRent.slotNum;
  ASSERT_GT(slotNum, 1);

  uint32_t firstSlot = 1 % slotNum;
  uint32_t secondSlot = (firstSlot + 1) % slotNum;
  uint64_t firstDbId = ctgTestRentDbIdForSlot(slotNum, firstSlot);
  uint64_t secondDbId = ctgTestRentDbIdForSlot(slotNum, secondSlot);

  SDbCacheInfo firstDb = {0};
  firstDb.dbId = (int64_t)firstDbId;
  firstDb.vgVersion = 1;
  firstDb.cfgVersion = -1;
  firstDb.tsmaVersion = -1;

  SDbCacheInfo secondDb = {0};
  secondDb.dbId = (int64_t)secondDbId;
  secondDb.vgVersion = 2;
  secondDb.cfgVersion = -1;
  secondDb.tsmaVersion = -1;
  (void)snprintf(firstDb.dbFName, sizeof(firstDb.dbFName), "1.throttle_%u", firstSlot);
  (void)snprintf(secondDb.dbFName, sizeof(secondDb.dbFName), "1.throttle_%u", secondSlot);

  code = ctgMetaRentAdd(&pCtg->dbRent, &firstDb, firstDb.dbId, sizeof(SDbCacheInfo));
  ASSERT_EQ(code, 0);
  code = ctgMetaRentAdd(&pCtg->dbRent, &secondDb, secondDb.dbId, sizeof(SDbCacheInfo));
  ASSERT_EQ(code, 0);

  SDbCacheInfo *dbs = NULL;
  uint32_t      num = 0;
  uint16_t      beforeRIdx = 0, afterRIdx = 0;

  atomic_store_64(&pCtg->dbRent.lastReadMsec, 0);
  beforeRIdx = (uint16_t)atomic_load_16((int16_t *)&pCtg->dbRent.slotRIdx);
  code = catalogGetExpiredDBs(pCtg, &dbs, &num);
  ASSERT_EQ(code, 0);
  afterRIdx = (uint16_t)atomic_load_16((int16_t *)&pCtg->dbRent.slotRIdx);
  ASSERT_NE(beforeRIdx, afterRIdx);
  ASSERT_EQ(ctgTestDbRentResultHasId(dbs, num, firstDbId), true);
  taosMemoryFreeClear(dbs);

  beforeRIdx = (uint16_t)atomic_load_16((int16_t *)&pCtg->dbRent.slotRIdx);
  code = catalogGetExpiredDBs(pCtg, &dbs, &num);
  ASSERT_EQ(code, 0);
  afterRIdx = (uint16_t)atomic_load_16((int16_t *)&pCtg->dbRent.slotRIdx);
  ASSERT_EQ(beforeRIdx, afterRIdx);
  ASSERT_EQ(num, 0);
  ASSERT_EQ(dbs, nullptr);

  taosMsleep((int32_t)(CTG_RENT_SLOT_SECOND * 1000) + 200);
  beforeRIdx = (uint16_t)atomic_load_16((int16_t *)&pCtg->dbRent.slotRIdx);
  code = catalogGetExpiredDBs(pCtg, &dbs, &num);
  ASSERT_EQ(code, 0);
  afterRIdx = (uint16_t)atomic_load_16((int16_t *)&pCtg->dbRent.slotRIdx);
  ASSERT_NE(beforeRIdx, afterRIdx);
  ASSERT_EQ(ctgTestDbRentResultHasId(dbs, num, secondDbId), true);
  taosMemoryFree(dbs);

  catalogDestroy();
}

TEST(rentTest, allRent) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;
  SVgroupInfo       vgInfo = {0};
  SVgroupInfo      *pvgInfo = NULL;
  SDBVgInfo         dbVgroup = {0};
  SArray           *vgList = NULL;
  ctgTestResetStop();
  SDbCacheInfo   *dbs = NULL;
  SSTableVersion *stable = NULL;
  uint32_t        num = 0;

  ctgTestInitLogFile();

  ctgTestSetRspDbVgroupsAndMultiSuperMeta();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");

  for (int32_t i = 1; i <= 10; ++i) {
    (void)sprintf(n.tname, "%s_%d", ctgTestSTablename, i);

    STableMeta *tableMeta = NULL;
    code = catalogGetSTableMeta(pCtg, mockPointer, &n, &tableMeta);
    ASSERT_EQ(code, 0);
    ASSERT_EQ(tableMeta->vgId, 0);
    ASSERT_EQ(tableMeta->tableType, TSDB_SUPER_TABLE);
    ASSERT_EQ(tableMeta->sversion, ctgTestSVersion);
    ASSERT_EQ(tableMeta->tversion, ctgTestTVersion);
    ASSERT_EQ(tableMeta->uid, ctgTestSuid + i);
    ASSERT_EQ(tableMeta->suid, ctgTestSuid + i);
    ASSERT_EQ(tableMeta->tableInfo.numOfColumns, ctgTestColNum);
    ASSERT_EQ(tableMeta->tableInfo.numOfTags, ctgTestTagNum);
    ASSERT_EQ(tableMeta->tableInfo.precision, 1);
    ASSERT_EQ(tableMeta->tableInfo.rowSize, 12);

    taosMemoryFree(tableMeta);

    while (ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM) < i) {
      taosMsleep(50);
    }

    code = catalogGetExpiredDBs(pCtg, &dbs, &num);
    ASSERT_EQ(code, 0);
    (void)printf("%d - expired dbNum:%d\n", i, num);
    if (dbs) {
      (void)printf("%d - expired dbId:%" PRId64 ", vgVersion:%d\n", i, dbs->dbId, dbs->vgVersion);
      taosMemoryFree(dbs);
      dbs = NULL;
    }

    code = catalogGetExpiredSTables(pCtg, &stable, &num);
    ASSERT_EQ(code, 0);
    (void)printf("%d - expired stableNum:%d\n", i, num);
    if (stable) {
      for (int32_t n = 0; n < num; ++n) {
        (void)printf("suid:%" PRId64 ", dbFName:%s, stbName:%s, sversion:%d, tversion:%d\n", stable[n].suid,
               stable[n].dbFName, stable[n].stbName, stable[n].sversion, stable[n].tversion);
      }
      taosMemoryFree(stable);
      stable = NULL;
    }
    (void)printf("*************************************************\n");

    taosSsleep(2);
  }

  catalogDestroy();
}

TEST(apiTest, catalogRefreshDBVgInfo_test) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_VGINFO;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  code = catalogRefreshDBVgInfo(pCtg, mockPointer, ctgTestDbname);
  ASSERT_EQ(code, 0);

  catalogDestroy();
}

TEST(apiTest, catalogChkAuth_test) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_USERAUTH;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SUserAuthInfo authInfo = {0};
  SUserAuthRes  authRes = {0};
  TAOS_STRCPY(authInfo.user, ctgTestUsername);
  toName(1, ctgTestDbname, ctgTestSTablename, &authInfo.tbName);
  authInfo.privType = PRIV_TBL_SELECT;
  authInfo.objType = PRIV_OBJ_TBL;
  SUserAuthRsp rsp = {0};
  code = catalogChkAuthFromCache(pCtg, &authInfo, &authRes, &rsp);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(rsp.exists, 0);

  code = catalogChkAuth(pCtg, mockPointer, &authInfo, &authRes);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(authRes.pass[AUTH_RES_BASIC], true);

  while (true) {
    uint64_t n = 0;
    ASSERT(0 == ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n));
    if (n != 1) {
      taosMsleep(50);
    } else {
      break;
    }
  }

  code = catalogChkAuthFromCache(pCtg, &authInfo, &authRes, &rsp);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(authRes.pass[AUTH_RES_BASIC], true);
  ASSERT_EQ(rsp.exists, 1);

  catalogDestroy();
}

TEST(apiTest, catalogRefreshGetTableCfg_test) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_VGINFO;
  ctgTestRspFunc[1] = CTGT_RSP_TBMETA;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);
  STableCfg *pCfg = NULL;

  code = catalogRefreshGetTableCfg(pCtg, mockPointer, &n, &pCfg);
  ASSERT_EQ(code, 0);
  ASSERT_TRUE(NULL != pCfg);
  ASSERT_EQ(pCfg->numOfColumns, ctgTestColNum);

  tFreeSTableCfgRsp((STableCfgRsp *)pCfg);
  taosMemoryFree(pCfg);

  catalogDestroy();
}

TEST(apiTest, catalogGetTableIndex_test) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_TBLINDEX;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);
  SArray *pRes = NULL;

  code = catalogGetTableIndex(pCtg, mockPointer, &n, &pRes);
  ASSERT_EQ(code, 0);
  ASSERT_TRUE(NULL != pRes);
  ASSERT_EQ(taosArrayGetSize(pRes), ctgTestIndexNum);

  taosArrayDestroyEx(pRes, tFreeSTableIndexInfo);

  catalogDestroy();
}


TEST(apiTest, catalogGetDBCfg_test) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_DBCFG;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SName n = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  TAOS_STRCPY(n.dbname, "db1");
  TAOS_STRCPY(n.tname, ctgTestTablename);

  SDbCfgInfo cfgInfo = {0};
  code = catalogGetDBCfg(pCtg, mockPointer, ctgTestDbname, &cfgInfo);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(cfgInfo.numOfVgroups, ctgTestVgNum);

  catalogDestroy();
}

TEST(apiTest, catalogGetQnodeList_test) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_QNODELIST;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SArray *qnodeList = taosArrayInit(10, sizeof(SQueryNodeLoad));
  code = catalogGetQnodeList(pCtg, mockPointer, qnodeList);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(taosArrayGetSize(qnodeList), ctgTestQnodeNum);

  for (int32_t i = 0; i < ctgTestQnodeNum; ++i) {
    SQueryNodeLoad *pLoad = (SQueryNodeLoad *)taosArrayGet(qnodeList, i);
    ASSERT_EQ(pLoad->addr.nodeId, i);
  }

  taosArrayDestroy(qnodeList);

  catalogDestroy();
}

TEST(apiTest, catalogGetUdfInfo_test) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_UDF;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SFuncInfo funcInfo = {0};
  code = catalogGetUdfInfo(pCtg, mockPointer, "func1", &funcInfo);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(funcInfo.funcType, ctgTestFuncType);

  catalogDestroy();
}

TEST(apiTest, catalogGetServerVersion_test) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_SVRVER;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  char *ver = NULL;
  code = catalogGetServerVersion(pCtg, mockPointer, &ver);
  ASSERT_EQ(code, 0);
  ASSERT_TRUE(0 == strcmp(ver, "1.0"));

  taosMemoryFree(ver);

  catalogDestroy();
}

TEST(apiTest, catalogUpdateTableIndex_test) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_SVRVER;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  STableIndexRsp rsp = {0};
  TAOS_STRCPY(rsp.dbFName, ctgTestDbname);
  TAOS_STRCPY(rsp.tbName, ctgTestSTablename);
  rsp.suid = ctgTestSuid;
  rsp.version = 1;
  code = catalogUpdateTableIndex(pCtg, &rsp);
  ASSERT_EQ(code, 0);

  catalogDestroy();
}

TEST(apiTest, catalogGetDnodeList_test) {
  struct SCatalog  *pCtg = NULL;
  SRequestConnInfo  connInfo = {0};
  SRequestConnInfo *mockPointer = (SRequestConnInfo *)&connInfo;

  ctgTestInitLogFile();

  TAOS_MEMSET(ctgTestRspFunc, 0, sizeof(ctgTestRspFunc));
  ctgTestRspIdx = 0;
  ctgTestRspFunc[0] = CTGT_RSP_DNODElIST;

  ctgTestSetRspByIdx();

  initQueryModuleMsgHandle();

  int32_t code = catalogInit(NULL);
  ASSERT_EQ(code, 0);

  code = catalogGetHandle(ctgTestClusterId, &pCtg);
  ASSERT_EQ(code, 0);

  SArray *pList = NULL;
  code = catalogGetDnodeList(pCtg, mockPointer, &pList);
  ASSERT_EQ(code, 0);
  ASSERT_EQ(taosArrayGetSize(pList), 1);

  SDNodeAddr *pAddr = (SDNodeAddr *)taosArrayGet(pList, 0);
  ASSERT_NE(pAddr, nullptr);
  ASSERT_EQ(pAddr->nodeId, 1);
  ASSERT_EQ(pAddr->epSet.eps[0].port, 6030);

  taosArrayDestroy(pList);

  catalogDestroy();
}

// ctgTestDbname is the full name of the database ("<acct>.<db>"); the table name of a request carries the short name
static const char *ctgTestAuthDb = "db1";

TEST(apiTest, cachedTableOwnerCheckTakesOneCatalogReadLock) {
  SCatalog catalog = {};
  catalog.userCache = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
  ASSERT_NE(catalog.userCache, nullptr);
  SCtgUserAuth user = {};
  user.userAuth.enable = 1;
  user.userAuth.userId = ctgTestAuthUserId;
  EXPECT_EQ(taosHashPut(catalog.userCache, ctgTestUsername, strlen(ctgTestUsername), &user, sizeof(user)), 0);

  Stub stub;
  stub.set(ctgGetTbMeta, +[](SCatalog*, SRequestConnInfo*, SCtgTbMetaCtx*, STableMeta** meta) -> int32_t {
    EXPECT_EQ(atomic_load_32(&gCtgMgmt.lock), 1);
    *meta = static_cast<STableMeta*>(taosMemoryCalloc(1, sizeof(STableMeta)));
    if (*meta == nullptr) return terrno;
    (*meta)->tableType = TSDB_NORMAL_TABLE;
    (*meta)->ownerId = ctgTestAuthUserId;
    return TSDB_CODE_SUCCESS;
  });

  SUserAuthInfo auth = {};
  TAOS_STRCPY(auth.user, ctgTestUsername);
  toName(1, ctgTestAuthDb, ctgTestTablename, &auth.tbName);
  auth.privType = PRIV_TBL_SELECT;
  auth.objType = PRIV_OBJ_TBL;
  SUserAuthRes result = {};
  SUserAuthRsp rsp = {};
  const bool savedExit = gCtgMgmt.exit;
  gCtgMgmt.exit = false;
  EXPECT_EQ(catalogChkAuthFromCache(&catalog, &auth, &result, &rsp), TSDB_CODE_SUCCESS);
  gCtgMgmt.exit = savedExit;
  EXPECT_TRUE(rsp.exists);
  EXPECT_TRUE(result.pass[AUTH_RES_BASIC]);
  EXPECT_EQ(atomic_load_32(&gCtgMgmt.lock), 0);
  taosHashCleanup(catalog.userCache);
}

// SELECT on <db>.<tb> granted to a user, keyed the way the auth check looks it up
static void ctgTestGrantTableSelect(SGetUserAuthRsp *pRsp, const char *tbName) {
  pRsp->objPrivs = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
  ASSERT_NE(pRsp->objPrivs, nullptr);
  const SPrivInfo *pInfo = privInfoGet(PRIV_TBL_SELECT);
  char             key[TSDB_PRIV_MAX_KEY_LEN] = {0};
  (void)privObjKey(pInfo, 1, ctgTestAuthDb, tbName, key, sizeof(key));
  SPrivObjPolicies policies = {0};
  policies.policy.set[PRIV_GROUP(PRIV_TBL_SELECT)] |= 1ULL << PRIV_OFFSET(PRIV_TBL_SELECT);
  ASSERT_EQ(taosHashPut(pRsp->objPrivs, key, strlen(key) + 1, &policies, sizeof(policies)), 0);
}

enum ECtgTestAuthExpect { CTG_TEST_AUTH_PASS, CTG_TEST_AUTH_REFUSED, CTG_TEST_AUTH_ERROR };

static void ctgTestUserAuthOnFetchedMeta(const char *tbName, int32_t asyncRspType, int64_t ownerId,
                                         ECtgTestAuthExpect expect, const char *grantedTable = NULL,
                                         bool freezeCache = false, int32_t *pMetaReqNum = NULL) {
  SCatalog           *pCtg = NULL;
  SRequestConnInfo    conn = {0};
  SCatalogReq         req = {0};
  SCtgTestAsyncResult result = {0};

  ctgTestAsyncRspType = asyncRspType;
  ctgTestMetaOwnerId = ownerId;
  ctgTestMetaReqNum = 0;
  ctgTestSetAsyncBatchRsp();
  initQueryModuleMsgHandle();
  ASSERT_EQ(catalogInit(NULL), 0);
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &pCtg), 0);
  ASSERT_EQ(tsem_init(&result.sem, 0, 0), 0);

  // the user is already known, so the check does not need the mnode (asynchronous update, the synchronous one
  // expects the caller to hold the catalog api lock)
  SGetUserAuthRsp userRsp = {0};
  TAOS_STRCPY(userRsp.user, ctgTestUsername);
  userRsp.version = 1;
  userRsp.enable = 1;
  userRsp.userId = ctgTestAuthUserId;
  if (NULL != grantedTable) {
    ctgTestGrantTableSelect(&userRsp, grantedTable);
  }
  ASSERT_EQ(ctgUpdateUserEnqueue(pCtg, &userRsp, false), 0);
  for (int32_t i = 0; i < 200; ++i) {
    uint64_t n = 0;
    ASSERT_EQ(0, ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n));
    if (n >= 1) {
      break;
    }
    taosMsleep(50);
  }

  if (freezeCache) {
    // freeze every later cache update: nothing fetched by the sub task reaches the cache
    ASSERT_EQ(ctgdEnableDebug(const_cast<char *>("stopUpdate"), true), 0);
  }

  req.pUser = taosArrayInit(1, sizeof(SUserAuthInfo));
  ASSERT_NE(req.pUser, nullptr);
  SUserAuthInfo authInfo = {0};
  TAOS_STRCPY(authInfo.user, ctgTestUsername);
  toName(1, ctgTestAuthDb, tbName, &authInfo.tbName);
  authInfo.privType = PRIV_TBL_SELECT;
  authInfo.objType = PRIV_OBJ_TBL;
  ASSERT_NE(taosArrayPush(req.pUser, &authInfo), nullptr);

  ASSERT_EQ(catalogAsyncGetAllMeta(pCtg, &conn, &req, ctgTestAsyncMetaCb, &result, NULL), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tsem_timewait(&result.sem, 10000), 0);

  EXPECT_EQ(result.code, TSDB_CODE_SUCCESS);  // the job itself succeeds, a failed check is reported in its result
  ASSERT_NE(result.meta.pUser, nullptr);
  ASSERT_EQ(taosArrayGetSize(result.meta.pUser), 1);
  SMetaRes *userRes = (SMetaRes *)taosArrayGet(result.meta.pUser, 0);
  ASSERT_NE(userRes, nullptr);
  if (CTG_TEST_AUTH_ERROR == expect) {
    EXPECT_NE(userRes->code, TSDB_CODE_SUCCESS);
  } else {
    EXPECT_EQ(userRes->code, TSDB_CODE_SUCCESS);
    ASSERT_NE(userRes->pRes, nullptr);
    EXPECT_EQ(((SUserAuthRes *)userRes->pRes)->pass[AUTH_RES_BASIC], CTG_TEST_AUTH_PASS == expect);
  }

  if (freezeCache) {
    (void)ctgdEnableDebug(const_cast<char *>("stopUpdate"), false);
  }
  if (NULL != pMetaReqNum) {
    *pMetaReqNum = ctgTestMetaReqNum;
  }
  ctgTestUnfreezeAtMetaReq = 0;
  taosArrayDestroy(req.pUser);
  catalogFreeMetaData(&result.meta);
  tsem_destroy(&result.sem);
  catalogDestroy();
  ctgTestMetaOwnerId = 0;
  ctgTestAsyncRspType = 0;
}

// table meta fetched by the sub task of the check, then written to the cache as usual
TEST(catalogAsync, userAuthNormalTableOwner) {
  ctgTestUserAuthOnFetchedMeta(ctgTestTablename, 0, ctgTestAuthUserId, CTG_TEST_AUTH_PASS);
}

TEST(catalogAsync, userAuthNormalTableNotOwner) {
  ctgTestUserAuthOnFetchedMeta(ctgTestTablename, 0, 0, CTG_TEST_AUTH_REFUSED);
}

// the user holds SELECT on the table itself, not being its owner
TEST(catalogAsync, userAuthNormalTableGranted) {
  ctgTestUserAuthOnFetchedMeta(ctgTestTablename, 0, 0, CTG_TEST_AUTH_PASS, ctgTestTablename);
}

TEST(catalogAsync, userAuthChildTableOwner) {
  ctgTestUserAuthOnFetchedMeta(ctgTestCTablename, CTGT_ASYNC_RSP_CHILD_TABLE, ctgTestAuthUserId, CTG_TEST_AUTH_PASS);
}

TEST(catalogAsync, userAuthChildTableNotOwner) {
  ctgTestUserAuthOnFetchedMeta(ctgTestCTablename, CTGT_ASYNC_RSP_CHILD_TABLE, 0, CTG_TEST_AUTH_REFUSED);
}

// the user holds SELECT on the super table only: a child table is checked against its super table
TEST(catalogAsync, userAuthChildTableGrantedOnSuperTable) {
  ctgTestUserAuthOnFetchedMeta(ctgTestCTablename, CTGT_ASYNC_RSP_CHILD_TABLE, 0, CTG_TEST_AUTH_PASS, ctgTestSTablename);
}

// the same with a SELECT on an unrelated table: the child must be refused
TEST(catalogAsync, userAuthChildTableGrantedOnOtherTable) {
  ctgTestUserAuthOnFetchedMeta(ctgTestCTablename, CTGT_ASYNC_RSP_CHILD_TABLE, 0, CTG_TEST_AUTH_REFUSED, "other_table");
}

// a query on a super table, which is what the customer's coredump was about
TEST(catalogAsync, userAuthSuperTableOwner) {
  ctgTestUserAuthOnFetchedMeta(ctgTestSTablename, CTGT_ASYNC_RSP_SUPER_TABLE, ctgTestAuthUserId, CTG_TEST_AUTH_PASS);
}

TEST(catalogAsync, userAuthSuperTableNotOwner) {
  ctgTestUserAuthOnFetchedMeta(ctgTestSTablename, CTGT_ASYNC_RSP_SUPER_TABLE, 0, CTG_TEST_AUTH_REFUSED);
}

TEST(catalogAsync, userAuthVirtualChildTableOwner) {
  ctgTestUserAuthOnFetchedMeta(ctgTestCTablename, CTGT_ASYNC_RSP_VIRTUAL_CHILD_TABLE, ctgTestAuthUserId,
                               CTG_TEST_AUTH_PASS);
}

TEST(catalogAsync, userAuthVirtualChildTableNotOwner) {
  ctgTestUserAuthOnFetchedMeta(ctgTestCTablename, CTGT_ASYNC_RSP_VIRTUAL_CHILD_TABLE, 0, CTG_TEST_AUTH_REFUSED);
}

// Nothing fetched by the sub task is kept in the cache (frozen with the "stopUpdate" debug switch; in the field the
// cache write is still queued, or the entry is removed again by a heartbeat or by a concurrent request).
// A normal table is decided on the fetched meta, whatever happens to the cache.
TEST(catalogAsync, userAuthNormalTableWithCacheFrozen) {
  ctgTestUserAuthOnFetchedMeta(ctgTestTablename, 0, ctgTestAuthUserId, CTG_TEST_AUTH_PASS, NULL, true);
}

// A child table also needs the name of its super table, which is looked up in the cache. When it is not there, the
// meta is fetched once more with a forced update; if the cache still lacks it, the check fails with an error instead of
// launching the sub task again and again until the stack overflows (coredump in ctgSetSubTaskCb).
TEST(catalogAsync, userAuthSuperTableWithCacheFrozen) {
  ctgTestUserAuthOnFetchedMeta(ctgTestSTablename, CTGT_ASYNC_RSP_SUPER_TABLE, ctgTestAuthUserId, CTG_TEST_AUTH_PASS,
                               NULL, true);
}

TEST(catalogAsync, userAuthChildTableWithCacheFrozenFailsWithoutRecursion) {
  ctgTestUserAuthOnFetchedMeta(ctgTestCTablename, CTGT_ASYNC_RSP_CHILD_TABLE, ctgTestAuthUserId, CTG_TEST_AUTH_ERROR,
                               NULL, true);
}

// The cache stays frozen for the first fetch and is released for the forced one: the super table name is missing after
// the first fetch, the forced fetch brings it back and the check passes.
TEST(catalogAsync, userAuthChildTableForcedRefetchFindsSuperTableName) {
  int32_t metaReqNum = 0;
  ctgTestUnfreezeAtMetaReq = 2;
  ctgTestUserAuthOnFetchedMeta(ctgTestCTablename, CTGT_ASYNC_RSP_CHILD_TABLE, ctgTestAuthUserId, CTG_TEST_AUTH_PASS,
                               NULL, true, &metaReqNum);
  EXPECT_EQ(metaReqNum, 2);
}

// A super table name that never gets into the cache costs at most two fetches of the child table, not one per loop.
TEST(catalogAsync, userAuthChildTableWithCacheFrozenFetchesAtMostTwice) {
  int32_t metaReqNum = 0;
  ctgTestUserAuthOnFetchedMeta(ctgTestCTablename, CTGT_ASYNC_RSP_CHILD_TABLE, ctgTestAuthUserId, CTG_TEST_AUTH_ERROR,
                               NULL, true, &metaReqNum);
  EXPECT_EQ(metaReqNum, CTG_USER_META_FETCH_MAX);
}

TEST(catalogAsync, userAuthVirtualChildTableWithCacheFrozenFailsWithoutRecursion) {
  ctgTestUserAuthOnFetchedMeta(ctgTestCTablename, CTGT_ASYNC_RSP_VIRTUAL_CHILD_TABLE, ctgTestAuthUserId,
                               CTG_TEST_AUTH_ERROR, NULL, true);
}

TEST(catalogAsync, batchRspReqTypeMismatch) {
  SCatalog            *pCtg = NULL;
  SRequestConnInfo     conn = {0};
  SCatalogReq           req = {0};
  SCtgTestAsyncResult   result = {0};
  SArray               *tablesReq = NULL;
  STablesReq           *tables = NULL;

  ctgTestAsyncRspType = CTGT_ASYNC_RSP_REQTYPE_MISMATCH;
  ctgTestSetAsyncBatchRsp();
  initQueryModuleMsgHandle();
  ASSERT_EQ(catalogInit(NULL), 0);
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &pCtg), 0);
  ASSERT_EQ(tsem_init(&result.sem, 0, 0), 0);

  ctgTestInitTablesReq(&tablesReq, &tables, ctgTestTablename);
  req.pTableName = tablesReq;
  ASSERT_EQ(catalogAsyncGetAllMeta(pCtg, &conn, &req, ctgTestAsyncMetaCb, &result, NULL), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tsem_timewait(&result.sem, 5000), 0);
  ASSERT_EQ(result.code, TSDB_CODE_SUCCESS);
  ASSERT_NE(result.meta.pTableMeta, nullptr);
  ASSERT_EQ(taosArrayGetSize(result.meta.pTableMeta), 1);

  SMetaRes *metaRes = (SMetaRes *)taosArrayGet(result.meta.pTableMeta, 0);
  ASSERT_NE(metaRes, nullptr);
  ASSERT_EQ(metaRes->code, TSDB_CODE_INVALID_MSG);
  ASSERT_EQ(metaRes->pRes, nullptr);

  catalogFreeMetaData(&result.meta);
  ctgTestDestroyTablesReq(tablesReq);
  ASSERT_EQ(tsem_destroy(&result.sem), 0);
  catalogDestroy();
  ctgTestAsyncRspType = 0;
}

TEST(catalogAsync, virtualSubtableMetaRequestInitializesMsgCtx) {
  SCatalog         ctg = {0};
  SCtgJob          job = {0};
  SCtgTask         task = {};
  SCtgVStbRefDbsCtx taskCtx = {0};
  SRequestConnInfo conn = {0};
  SVgroupInfo      vgInfo = {0};
  SName            name = {TSDB_TABLE_NAME_T, 1, {0}, {0}};

  initQueryModuleMsgHandle();
  TAOS_STRCPY(name.dbname, "db1");
  TAOS_STRCPY(name.tname, "vstb1");

  job.subTaskNum = 1;
  job.pBatchs = taosHashInit(CTG_DEFAULT_BATCH_NUM, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false,
                             HASH_NO_LOCK);
  ASSERT_NE(job.pBatchs, nullptr);

  task.type = CTG_TASK_GET_V_STBREFDBS;
  task.taskId = 0;
  task.pJob = &job;
  task.taskCtx = &taskCtx;
  task.msgCtxs = taosArrayInit_s(sizeof(SCtgMsgCtx), 1);
  ASSERT_NE(task.msgCtxs, nullptr);
  taskCtx.pNames = &name;

  vgInfo.vgId = 1;
  vgInfo.epSet.numOfEps = 1;
  TAOS_STRCPY(vgInfo.epSet.eps[0].fqdn, "localhost");
  vgInfo.epSet.eps[0].port = 6030;

  SCtgTaskReq req = {.pTask = &task, .msgIdx = 0};
  ASSERT_EQ(ctgGetVSubtablesMetaFromVnode(&ctg, &conn, 1, &vgInfo, &req), TSDB_CODE_SUCCESS);

  SCtgMsgCtx *msgCtx = static_cast<SCtgMsgCtx *>(CTG_GET_TASK_MSGCTX(&task, 0));
  ASSERT_NE(msgCtx, nullptr);
  ASSERT_EQ(msgCtx->reqType, TDMT_VND_VSUBTABLES_META);

  ctgFreeBatchs(job.pBatchs);
  taosArrayDestroy(task.msgCtxs);
}

TEST(catalogAsync, virtualTableNamePreserved) {
  SCatalog            *pCtg = NULL;
  SRequestConnInfo     conn = {0};
  SCatalogReq           req = {0};
  SCtgTestAsyncResult   result = {0};
  SArray               *tablesReq = NULL;
  STablesReq           *tables = NULL;

  ctgTestAsyncRspType = CTGT_ASYNC_RSP_VIRTUAL_TABLE_NAME;
  ctgTestSetAsyncBatchRsp();
  initQueryModuleMsgHandle();
  ASSERT_EQ(catalogInit(NULL), 0);
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &pCtg), 0);
  ASSERT_EQ(tsem_init(&result.sem, 0, 0), 0);

  ctgTestInitTablesReq(&tablesReq, &tables, "vctb1");
  req.pTableName = tablesReq;
  ASSERT_EQ(catalogAsyncGetAllMeta(pCtg, &conn, &req, ctgTestAsyncMetaCb, &result, NULL), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tsem_timewait(&result.sem, 5000), 0);
  ASSERT_EQ(result.code, TSDB_CODE_SUCCESS);
  ASSERT_NE(result.meta.pTableMeta, nullptr);
  ASSERT_EQ(taosArrayGetSize(result.meta.pTableMeta), 1);

  SMetaRes *metaRes = (SMetaRes *)taosArrayGet(result.meta.pTableMeta, 0);
  ASSERT_NE(metaRes, nullptr);
  ASSERT_EQ(metaRes->code, TSDB_CODE_SUCCESS);
  ASSERT_NE(metaRes->pRes, nullptr);
  STableMeta *meta = (STableMeta *)metaRes->pRes;
  ASSERT_EQ(meta->tableType, TSDB_VIRTUAL_CHILD_TABLE);
  ASSERT_EQ(meta->numOfColRefs, 2);
  ASSERT_STREQ((char *)meta + TABLE_META_FULL_SIZE(meta), "vctb1");

  catalogFreeMetaData(&result.meta);
  ctgTestDestroyTablesReq(tablesReq);
  ASSERT_EQ(tsem_destroy(&result.sem), 0);
  catalogDestroy();
  ctgTestAsyncRspType = 0;
}

TEST(catalogAsync, tsmaNullStreamAddrReturnsInvalidMessage) {
  SCatalog            *pCtg = NULL;
  SRequestConnInfo     conn = {0};
  SCatalogReq           req = {0};
  SCtgTestAsyncResult   result = {0};
  SArray               *tablesReq = NULL;
  STablesReq           *tables = NULL;
  int32_t               oldTsQuerySmaOptimize = tsQuerySmaOptimize;

  ctgTestAsyncRspType = CTGT_ASYNC_RSP_TSMA_NULL_STREAM_ADDR;
  ctgTestSetAsyncBatchRsp();
  initQueryModuleMsgHandle();
  ASSERT_EQ(catalogInit(NULL), 0);
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &pCtg), 0);
  ASSERT_EQ(tsem_init(&result.sem, 0, 0), 0);

  tsQuerySmaOptimize = 1;
  ctgTestInitTablesReq(&tablesReq, &tables, ctgTestTablename);
  req.pTableTSMAs = tablesReq;
  ASSERT_EQ(catalogAsyncGetAllMeta(pCtg, &conn, &req, ctgTestAsyncMetaCb, &result, NULL), TSDB_CODE_SUCCESS);
  ASSERT_EQ(tsem_timewait(&result.sem, 5000), 0);
  ASSERT_EQ(result.code, TSDB_CODE_SUCCESS);
  ASSERT_NE(result.meta.pTableTsmas, nullptr);
  ASSERT_EQ(taosArrayGetSize(result.meta.pTableTsmas), 1);

  SMetaRes *metaRes = (SMetaRes *)taosArrayGet(result.meta.pTableTsmas, 0);
  ASSERT_NE(metaRes, nullptr);
  ASSERT_EQ(metaRes->code, TSDB_CODE_INVALID_MSG);

  catalogFreeMetaData(&result.meta);
  ctgTestDestroyTablesReq(tablesReq);
  tsQuerySmaOptimize = oldTsQuerySmaOptimize;
  ASSERT_EQ(tsem_destroy(&result.sem), 0);
  catalogDestroy();
  ctgTestAsyncRspType = 0;
}

TEST(apiTest, ctgEnqueueStopQueueDestroyOrder_test) {
  // NOTE: Direct memset on global variable triggers ASAN global-buffer-overflow
  // when sizeof differs between test and library compilation units.
  // Only initialize the fields needed for this test.
  gCtgMgmt.exit = false;
  gCtgMgmt.queue.stopQueue = false;
  taosInitRWLatch(&gCtgMgmt.lock);
  taosInitRWLatch(&gCtgMgmt.queue.qlock);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tsem_init(&gCtgMgmt.queue.reqSem, 0, 0));

  gCtgMgmt.queue.head = (SCtgQNode *)taosMemoryCalloc(1, sizeof(SCtgQNode));
  ASSERT_NE(gCtgMgmt.queue.head, nullptr);
  gCtgMgmt.queue.tail = gCtgMgmt.queue.head;
  gCtgMgmt.queue.stopQueue = true;

  SCtgCacheOperation *operation = (SCtgCacheOperation *)taosMemoryCalloc(1, sizeof(SCtgCacheOperation));
  ASSERT_NE(operation, nullptr);
  operation->opId = CTG_OP_DROP_DB_CACHE;
  operation->syncOp = true;

  ctgTestResetStopQueueDestroyState();

  int32_t code = ctgEnqueue(NULL, operation, NULL);

  EXPECT_EQ(code, TSDB_CODE_CTG_EXIT);
  EXPECT_EQ(ctgTestGetStopQueueDestroyCount(), 1);
  EXPECT_TRUE(ctgTestDidStopQueueDestroyRspSemBeforeFree());

  TAOS_UNUSED(tsem_destroy(&gCtgMgmt.queue.reqSem));
  taosMemoryFreeClear(gCtgMgmt.queue.head);
  gCtgMgmt.queue.tail = NULL;
}

TEST(apiTest, ctgDropTSMAForTbEnqueueOwnershipTransfer_test) {
  SCatalog      ctg = {0};
  SCtgDBCache   dbCache = {0};
  SCtgTSMACache tsmaCache = {0};
  STSMACache    tsma = {0};
  STSMACache   *pTsma = &tsma;
  SName         name = {TSDB_TABLE_NAME_T, 1, {0}, {0}};
  char          dbFName[TSDB_DB_FNAME_LEN] = {0};

  TAOS_STRCPY(name.dbname, "db1");
  TAOS_STRCPY(name.tname, "tb1");
  ASSERT_EQ(tNameGetFullDbName(&name, dbFName), TSDB_CODE_SUCCESS);

  ctg.dbCache = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
  ASSERT_NE(ctg.dbCache, nullptr);

  dbCache.tsmaCache = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), true, HASH_ENTRY_LOCK);
  ASSERT_NE(dbCache.tsmaCache, nullptr);
  taosInitRWLatch(&dbCache.dbLock);

  tsmaCache.pTsmas = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(tsmaCache.pTsmas, nullptr);
  taosInitRWLatch(&tsmaCache.tsmaLock);

  tsma.dbId = 101;
  tsma.suid = 202;
  tsma.tsmaId = 303;
  TAOS_STRCPY(tsma.name, "tsma1");
  TAOS_STRCPY(tsma.tb, name.tname);
  TAOS_STRCPY(tsma.dbFName, dbFName);

  ASSERT_NE(taosArrayPush(tsmaCache.pTsmas, &pTsma), nullptr);
  ASSERT_EQ(taosHashPut(dbCache.tsmaCache, name.tname, strlen(name.tname), &tsmaCache, sizeof(tsmaCache)), TSDB_CODE_SUCCESS);
  ASSERT_EQ(taosHashPut(ctg.dbCache, dbFName, strlen(dbFName), &dbCache, sizeof(dbCache)), TSDB_CODE_SUCCESS);

  ctgTestResetDropTsmaForTbEnqueueState();
  ctgTestSetDropTsmaForTbEnqueueFailAfterOwnershipOnce(TSDB_CODE_CTG_EXIT);

  ASSERT_EQ(ctgDropTSMAForTbEnqueue(&ctg, &name, false), TSDB_CODE_CTG_EXIT);
  ASSERT_TRUE(ctgTestDidDropTsmaForTbEnqueueOwnershipFailureFire());
  ASSERT_EQ(ctgTestGetDropTsmaForTbCallerCleanupCount(), 0);

  ctgTestResetDropTsmaForTbEnqueueState();
  taosArrayDestroy(tsmaCache.pTsmas);
  taosHashCleanup(dbCache.tsmaCache);
  taosHashCleanup(ctg.dbCache);
}


// ---------------------------------------------------------------------------
// View metadata cache regression tests
// ---------------------------------------------------------------------------

static SViewMetaRsp *ctgTestBuildViewMetaRsp(const char *viewName, uint64_t viewId, int32_t version) {
  SViewMetaRsp *pRsp = (SViewMetaRsp *)taosMemoryCalloc(1, sizeof(SViewMetaRsp));
  if (NULL == pRsp) {
    return NULL;
  }

  TAOS_STRCPY(pRsp->name, viewName);
  TAOS_STRCPY(pRsp->dbFName, "1.db_view_test");
  pRsp->dbId = 0x1234;
  pRsp->viewId = viewId;
  pRsp->version = version;
  pRsp->precision = TSDB_TIME_PRECISION_MILLI;
  pRsp->type = 1;
  pRsp->numOfCols = 1;
  pRsp->querySql = tstrdup("select ts from t");
  pRsp->createUser = tstrdup("root");
  pRsp->pSchema = (SSchema *)taosMemoryCalloc(1, sizeof(SSchema));
  if (NULL == pRsp->querySql || NULL == pRsp->createUser || NULL == pRsp->pSchema) {
    tFreeSViewMetaRsp(pRsp);
    taosMemoryFree(pRsp);
    return NULL;
  }

  TAOS_STRCPY(pRsp->pSchema[0].name, "ts");
  pRsp->pSchema[0].type = TSDB_DATA_TYPE_TIMESTAMP;
  pRsp->pSchema[0].bytes = sizeof(int64_t);
  pRsp->pSchema[0].colId = PRIMARYKEY_TIMESTAMP_COL_ID;
  return pRsp;
}

static int64_t ctgTestLoadDynViewVer(SCatalog *pCtg) {
  return atomic_load_64((volatile int64_t *)&pCtg->dynViewVer.dynViewVer);
}

static SCtgViewCache *ctgTestGetViewCache(SCatalog *pCtg, const char *dbFName, const char *viewName) {
  if (NULL == pCtg->dbCache || NULL == dbFName || NULL == viewName) {
    return NULL;
  }

  SCtgDBCache *dbCache = (SCtgDBCache *)taosHashGet(pCtg->dbCache, dbFName, strlen(dbFName));
  if (NULL == dbCache || NULL == dbCache->viewCache) {
    return NULL;
  }

  return (SCtgViewCache *)taosHashGet(dbCache->viewCache, viewName, strlen(viewName));
}

// A stale view metadata update (older or equal version) must not overwrite a newer
// cached instance. Newer versions, including a recreated instance, are accepted.
TEST(viewMetaCache, rejectStaleVersion) {
  struct SCatalog *pCtg = NULL;

  ctgTestInitLogFile();
  ASSERT_EQ(catalogInit(NULL), 0);
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &pCtg), 0);

  SViewMetaRsp *pRsp = ctgTestBuildViewMetaRsp("v_guard", 0x1001, 2);
  ASSERT_NE(pRsp, nullptr);
  ASSERT_EQ(catalogUpdateViewMeta(pCtg, pRsp), TSDB_CODE_SUCCESS);  // consumed by the catalog

  SCtgViewCache *pCache = ctgTestGetViewCache(pCtg, "1.db_view_test", "v_guard");
  ASSERT_NE(pCache, nullptr);
  ASSERT_NE(pCache->pMeta, nullptr);
  ASSERT_EQ(pCache->pMeta->viewId, 0x1001u);
  ASSERT_EQ(pCache->pMeta->version, 2);

  // Same instance, older version: rejected.
  pRsp = ctgTestBuildViewMetaRsp("v_guard", 0x1001, 1);
  ASSERT_NE(pRsp, nullptr);
  ASSERT_EQ(catalogUpdateViewMeta(pCtg, pRsp), TSDB_CODE_SUCCESS);
  pCache = ctgTestGetViewCache(pCtg, "1.db_view_test", "v_guard");
  ASSERT_NE(pCache, nullptr);
  ASSERT_NE(pCache->pMeta, nullptr);
  ASSERT_EQ(pCache->pMeta->version, 2);

  // Out-of-order response from an older (replaced) instance: rejected.
  pRsp = ctgTestBuildViewMetaRsp("v_guard", 0x0999, 1);
  ASSERT_NE(pRsp, nullptr);
  ASSERT_EQ(catalogUpdateViewMeta(pCtg, pRsp), TSDB_CODE_SUCCESS);
  pCache = ctgTestGetViewCache(pCtg, "1.db_view_test", "v_guard");
  ASSERT_NE(pCache, nullptr);
  ASSERT_NE(pCache->pMeta, nullptr);
  ASSERT_EQ(pCache->pMeta->version, 2);
  ASSERT_EQ(pCache->pMeta->viewId, 0x1001u);

  // A newer version from a recreated instance: accepted.
  pRsp = ctgTestBuildViewMetaRsp("v_guard", 0x1002, 3);
  ASSERT_NE(pRsp, nullptr);
  ASSERT_EQ(catalogUpdateViewMeta(pCtg, pRsp), TSDB_CODE_SUCCESS);
  pCache = ctgTestGetViewCache(pCtg, "1.db_view_test", "v_guard");
  ASSERT_NE(pCache, nullptr);
  ASSERT_NE(pCache->pMeta, nullptr);
  ASSERT_EQ(pCache->pMeta->version, 3);
  ASSERT_EQ(pCache->pMeta->viewId, 0x1002u);

  catalogDestroy();
}

TEST(clusterCache, lazyInitializationCanRetryAfterTimerOrWorkerFailure) {
  static void *oldGeneration;
  static int32_t failedPool;
  ctgTestInitLogFile();
  SCatalog *handle = nullptr;
  {
    Stub stub;
    stub.set(taosTmrStart, +[](TAOS_TMR_CALLBACK, int32_t, void *param, void *) -> tmr_h {
      oldGeneration = param;
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return nullptr;
    });
    EXPECT_EQ(catalogInit(nullptr), TSDB_CODE_OUT_OF_MEMORY);
  }
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &handle), TSDB_CODE_CTG_NOT_READY);

  {
    Stub stub;
    stub.set(ctgStartUpdateThread, +[]() -> int32_t {
      EXPECT_EQ(gCtgMgmt.pCluster, nullptr);
      failedPool = gCtgMgmt.jobPool;
      return TSDB_CODE_CTG_SYS_ERROR;
    });
    EXPECT_EQ(catalogInit(nullptr), TSDB_CODE_CTG_SYS_ERROR);
  }
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &handle), TSDB_CODE_CTG_NOT_READY);
  EXPECT_EQ(gCtgMgmt.queue.head, nullptr);
  EXPECT_EQ(gCtgMgmt.queue.tail, nullptr);
  EXPECT_EQ(gCtgMgmt.timer, nullptr);
  EXPECT_EQ(gCtgMgmt.cacheTimer, nullptr);
  int32_t refs = -1;
  ASSERT_EQ(taosGetRefSetCount(failedPool, &refs), TSDB_CODE_SUCCESS);
  EXPECT_EQ(refs, 0);

  ASSERT_EQ(catalogInit(nullptr), TSDB_CODE_SUCCESS);
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &handle), TSDB_CODE_SUCCESS);
  ASSERT_NE(handle, nullptr);
  {
    Stub stub;
    stub.set(taosTmrReset, +[](TAOS_TMR_CALLBACK, int32_t, void *, void *, tmr_h *) {
      ADD_FAILURE() << "A callback from an earlier initialization rearmed the cache timer";
      return false;
    });
    ctgProcessTimerEvent(oldGeneration, nullptr);
  }
  EXPECT_EQ(catalogGetStreamReloadHandle(ctgTestClusterId, &handle), TSDB_CODE_SUCCESS);
  catalogDestroy();
}

TEST(clusterCache, shutdownWakesPendingRequestWithoutEnqueuingAStopOperation) {
  SCatalog *handle = nullptr;
  ctgTestInitLogFile();
  ASSERT_EQ(catalogInit(nullptr), TSDB_CODE_SUCCESS);
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &handle), TSDB_CODE_SUCCESS);

  SCtgCacheOperation op = {};
  op.opId = CTG_OP_REPLACE_EXT_SOURCE_CACHE;
  op.syncOp = true;
  ASSERT_EQ(tsem_init(&op.rspSem, 0, 0), TSDB_CODE_SUCCESS);
  auto *msg = (SCtgReplaceExtSourceCacheMsg *)taosMemoryCalloc(1, sizeof(SCtgReplaceExtSourceCacheMsg));
  ASSERT_NE(msg, nullptr);
  msg->pCtg = handle;
  msg->pNewHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ASSERT_NE(msg->pNewHash, nullptr);
  int32_t key = 1;
  bool released = false;
  bool *releasedPtr = &released;
  taosHashSetFreeFp(msg->pNewHash, +[](void *value) { **(bool **)value = true; });
  ASSERT_EQ(taosHashPut(msg->pNewHash, &key, sizeof(key), &releasedPtr, sizeof(releasedPtr)), TSDB_CODE_SUCCESS);
  op.data = msg;

  // Leave one pending request on an idle worker. Shutdown supplies the only wakeup.
  auto *node = (SCtgQNode *)taosMemoryCalloc(1, sizeof(SCtgQNode));
  ASSERT_NE(node, nullptr);
  node->op = &op;
  taosWLockLatch(&gCtgMgmt.queue.qlock);
  gCtgMgmt.queue.tail->next = node;
  gCtgMgmt.queue.tail = node;
  ++gCtgMgmt.queue.qRemainNum;
  taosWUnLockLatch(&gCtgMgmt.queue.qlock);
  auto enqueued = gCtgMgmt.statInfo.runtime.numOfOpEnqueue;
  auto aborted = gCtgMgmt.statInfo.runtime.numOfOpAbort;

  catalogDestroy();

  EXPECT_EQ(gCtgMgmt.statInfo.runtime.numOfOpEnqueue, enqueued);
  EXPECT_EQ(gCtgMgmt.statInfo.runtime.numOfOpAbort, aborted + 1);
  EXPECT_EQ(tsem_timewait(&op.rspSem, 100), TSDB_CODE_SUCCESS);
  EXPECT_EQ(tsem_destroy(&op.rspSem), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(released);
  EXPECT_EQ(gCtgMgmt.queue.qRemainNum, 0u);
  EXPECT_EQ(gCtgMgmt.queue.head, nullptr);
  EXPECT_EQ(gCtgMgmt.queue.tail, nullptr);
  EXPECT_EQ(gCtgMgmt.pCluster, nullptr);
}

TEST(clusterCache, reloadVirtualReferenceBatchPropagatesTransportTimeout) {
  Stub stub;
  stub.set(rpcSendRecvWithTimeout, +[](void* param, SEpSet*, SRpcMsg* req, SRpcMsg*, int8_t*, int32_t timeout) -> int32_t {
    ++*static_cast<int*>(param);
    EXPECT_GT(timeout, 0);
    rpcFreeCont(req->pCont);
    return TSDB_CODE_TIMEOUT_ERROR;
  });
  initQueryModuleMsgHandle();
  SCatalog* catalog = nullptr;
  ASSERT_EQ(0, catalogInit(nullptr));
  ASSERT_EQ(0, catalogGetHandle(ctgTestClusterId, &catalog));
  int calls = 0;
  SRequestConnInfo conn = {};
  conn.pTrans = &calls;
  SName name = {TSDB_TABLE_NAME_T, 1, "db", "vst"};
  SCatalogReq req = {};
  req.pVStbRefDbs = taosArrayFromList(&name, 1, sizeof(name));
  ASSERT_NE(req.pVStbRefDbs, nullptr);
  SArray* refs = nullptr;
  EXPECT_EQ(TSDB_CODE_TIMEOUT_ERROR, catalogGetVStbRefsSync(catalog, &conn, &req, &refs));
  EXPECT_EQ(nullptr, refs);
  EXPECT_EQ(1, calls);
  taosArrayDestroy(req.pVStbRefDbs);
  catalogDestroy();
}

TEST(clusterCache, rejectedCallbackCanCloseCatalogAfterUnlock) {
  Stub stub;
  stub.set(taosAsyncExec, +[](__async_exec_fn_t, void*, int32_t*) -> int32_t { return TSDB_CODE_APP_IS_STOPPING; });
  SCatalog* catalog = nullptr;
  ASSERT_EQ(0, catalogInit(nullptr));
  ASSERT_EQ(0, catalogGetHandle(ctgTestClusterId, &catalog));
  SCatalogReq req = {};
  SRequestConnInfo conn = {};
  int calls = 0;
  auto cb = [](SMetaData*, void* param, int32_t code) {
    ++*static_cast<int*>(param);
    EXPECT_EQ(0, code);
    ASSERT_EQ(0, atomic_load_32(&gCtgMgmt.lock));
    catalogDestroy();
  };
  EXPECT_EQ(0, catalogAsyncGetAllMeta(catalog, &conn, &req, cb, &calls, nullptr));
  EXPECT_EQ(1, calls);
  EXPECT_EQ(-1, gCtgMgmt.jobPool);
  catalogDestroy();
}

TEST(clusterCache, reloadUsesAFreshCompilerCacheForTheSameCluster) {
  SCatalog *target = nullptr;
  SCatalog *client = nullptr;
  ctgTestInitLogFile();
  ASSERT_EQ(catalogInit(nullptr), TSDB_CODE_SUCCESS);
  ASSERT_EQ(catalogGetStreamReloadHandle(ctgTestClusterId, &target), TSDB_CODE_SUCCESS);
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &client), TSDB_CODE_SUCCESS);
  ASSERT_NE(target, client);
  EXPECT_EQ(target->clusterId, client->clusterId);

  auto putView = [](SCatalog *catalog, int32_t version) {
    auto *view = ctgTestBuildViewMetaRsp("v_reload", 7, version);
    ASSERT_NE(view, nullptr);
    ASSERT_EQ(catalogUpdateViewMeta(catalog, view), TSDB_CODE_SUCCESS);
  };
  putView(target, 1);
  putView(client, 1);
  ASSERT_NE(ctgTestGetViewCache(target, "1.db_view_test", "v_reload"), nullptr);
  {
    // Clearing one handle must not depend on allocating replacement hashes or rent slots.
    Stub stub;
    stub.set(taosHashInit, +[](size_t, _hash_fn_t, bool, SHashLockTypeE) -> SHashObj * { return nullptr; });
    stub.set(ctgMetaRentInit, +[](SCtgRentMgmt *, uint32_t, int8_t, int32_t) { return TSDB_CODE_OUT_OF_MEMORY; });
    SCatalog *next = nullptr;
    ASSERT_EQ(catalogGetStreamReloadHandle(ctgTestClusterId, &next), TSDB_CODE_SUCCESS);
    ASSERT_EQ(next, target);
  }
  EXPECT_EQ(ctgTestGetViewCache(target, "1.db_view_test", "v_reload"), nullptr);
  ASSERT_NE(ctgTestGetViewCache(client, "1.db_view_test", "v_reload"), nullptr);
  ASSERT_NE(target->dbCache, nullptr);
  ASSERT_NE(target->userCache, nullptr);
  ASSERT_NE(target->dbRent.slots, nullptr);
  ASSERT_NE(target->stbRent.slots, nullptr);
  ASSERT_NE(target->viewRent.slots, nullptr);
  ASSERT_NE(target->tsmaRent.slots, nullptr);
  putView(target, 2);
  auto *updated = ctgTestGetViewCache(target, "1.db_view_test", "v_reload");
  ASSERT_NE(updated, nullptr);
  ASSERT_NE(updated->pMeta, nullptr);
  EXPECT_EQ(updated->pMeta->version, 2);
  catalogDestroy();
}

TEST(clusterCache, reloadPreservesClientExternalSourceAndDisabledPushdown) {
  SCatalog *client = nullptr, *compiler = nullptr;
  ctgTestInitLogFile();
  ASSERT_EQ(catalogInit(nullptr), TSDB_CODE_SUCCESS);
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &client), TSDB_CODE_SUCCESS);

  SGetExtSourceRsp source = {};
  tstrncpy(source.source_name, "meters", sizeof(source.source_name));
  source.type = EXT_SOURCE_ORACLE;
  auto *sources = taosArrayFromList(&source, 1, sizeof(source));
  ASSERT_NE(sources, nullptr);
  int32_t code = catalogUpdateAllExtSources(client, 17, sources);
  taosArrayDestroy(sources);
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);
  // Preparing the compiler handle drains the earlier heartbeat update for the client.
  ASSERT_EQ(catalogGetStreamReloadHandle(ctgTestClusterId, &compiler), TSDB_CODE_SUCCESS);
  ASSERT_EQ(ctgUpdateExtSourceEnqueue(compiler, source.source_name, &source, false), TSDB_CODE_SUCCESS);
  SExtCapDemoteSpec demotion = {};
  demotion.kind = EXT_DEMOTE_KIND_CLAUSE;
  demotion.reasonCode = EXT_DEMOTE_REASON_USER_FORCED;
  demotion.detail.clauseKind = EXT_CLAUSE_FILTER;
  ASSERT_EQ(catalogDemoteExtSourceCapability(client, source.source_name, &demotion), TSDB_CODE_SUCCESS);

  SExtSourceCapability cap = {};
  bool found = false;
  ASSERT_EQ(catalogGetExtSourceCapability(compiler, source.source_name, &cap, &found), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(found);
  extCapDestroy(&cap);
  // A source cached by an earlier compile must miss on the next compile.
  ASSERT_EQ(catalogGetStreamReloadHandle(ctgTestClusterId, &compiler), TSDB_CODE_SUCCESS);
  ASSERT_EQ(catalogGetExtSourceCapability(compiler, source.source_name, &cap, &found), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(found);
  extCapDestroy(&cap);
  ASSERT_EQ(catalogGetExtSourceCapability(client, source.source_name, &cap, &found), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(found);
  EXPECT_TRUE(capDisabled(&cap, nullptr, EXT_DEMOTE_KIND_CLAUSE, &demotion.detail.clauseKind));
  extCapDestroy(&cap);
  int64_t version = 0;
  ASSERT_EQ(catalogGetExtSrcGlobalVer(client, &version), TSDB_CODE_SUCCESS);
  EXPECT_EQ(version, 17);
  catalogDestroy();
}

static void ctgTestAddViewRent(SCatalog *pCtg, int32_t idx, uint32_t slotNum) {
  SViewVersion view = {0};
  view.viewId = (uint64_t)idx * slotNum + (uint64_t)(idx % (int32_t)slotNum);
  view.dbId = 0x55;
  view.version = 1;
  (void)snprintf(view.dbFName, sizeof(view.dbFName), "1.db_view_sweep");
  (void)snprintf(view.viewName, sizeof(view.viewName), "v_sweep_%d", idx);
  ASSERT_EQ(ctgMetaRentAdd(&pCtg->viewRent, &view, (int64_t)view.viewId, sizeof(SViewVersion)), TSDB_CODE_SUCCESS);
}

// One heartbeat batch must carry at least CTG_VIEW_HB_MIN_NUM view versions when
// the cached views are spread over several rent slots, and the global version may
// only be committed after every slot has been verified.
TEST(viewSweep, batchAndCommitOnlyAfterAllSlots) {
  struct SCatalog *pCtg = NULL;

  ctgTestInitLogFile();
  ASSERT_EQ(catalogInit(NULL), 0);
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &pCtg), 0);

  uint32_t slotNum = pCtg->viewRent.slotNum;
  ASSERT_GT(slotNum, 1u);

  const int32_t viewNum = (int32_t)slotNum * 4 + 1;
  for (int32_t i = 0; i < viewNum; ++i) {
    ctgTestAddViewRent(pCtg, i, slotNum);
  }

  SDynViewVersion svrVer = {.svrBootTs = 123, .dynViewVer = 7};
  uint32_t        collected = 0;
  int32_t         round = 0;
  int64_t         reqId = 100;

  while (round < (int32_t)slotNum + 2) {
    SViewVersion    *views = NULL;
    uint32_t         num = 0;
    SDynViewVersion *dynVer = NULL;

    ASSERT_EQ(catalogGetExpiredViews(pCtg, reqId, &views, &num, &dynVer), TSDB_CODE_SUCCESS);
    ASSERT_NE(dynVer, nullptr);
    ASSERT_EQ(dynVer->dynViewVer, 0u);  // the client reports the committed version

    if (round == 0 && num > 0) {
      ASSERT_GE(num, CTG_VIEW_HB_MIN_NUM);
      ASSERT_LT(num, (uint32_t)viewNum);
    }

    collected += num;
    taosMemoryFree(views);
    taosMemoryFree(dynVer);
    dynVer = NULL;
    views = NULL;

    if (num > 0) {
      ASSERT_EQ(catalogApplyViewHbVersion(pCtg, &svrVer, reqId), TSDB_CODE_SUCCESS);
    }

    // The committed version must stay untouched until the whole rent is verified.
    if (ctgTestLoadDynViewVer(pCtg) != (int64_t)svrVer.dynViewVer) {
      ASSERT_EQ(ctgTestLoadDynViewVer(pCtg), 0);
    }

    ASSERT_EQ(catalogViewSweepTryCommit(pCtg), TSDB_CODE_SUCCESS);

    round++;
    reqId++;

    if (ctgTestLoadDynViewVer(pCtg) == (int64_t)svrVer.dynViewVer) {
      break;
    }
  }

  ASSERT_EQ(collected, (uint32_t)viewNum);
  ASSERT_EQ(ctgTestLoadDynViewVer(pCtg), (int64_t)svrVer.dynViewVer);
  ASSERT_FALSE(pCtg->viewSweep.hasPending);

  catalogDestroy();
}

// A response carrying a stale request id must not advance the sweep; a missing
// response (timeout) and a send/receive failure must drop the outstanding round so the
// batch can be re-sent; a response without a version change closes the idle round; slots
// that only contain empty rent entries are verified locally and let the sweep commit.
TEST(viewSweep, staleReqIdTimeoutAndHbError) {
  struct SCatalog *pCtg = NULL;

  ctgTestInitLogFile();
  ASSERT_EQ(catalogInit(NULL), 0);
  ASSERT_EQ(catalogGetHandle(ctgTestClusterId, &pCtg), 0);

  uint32_t slotNum = pCtg->viewRent.slotNum;
  ASSERT_GT(slotNum, 1u);

  ctgTestAddViewRent(pCtg, 0, slotNum);

  SDynViewVersion svrVer = {.svrBootTs = 321, .dynViewVer = 9};
  SViewVersion    *views = NULL;
  uint32_t         num = 0;
  SDynViewVersion *dynVer = NULL;

  // Idle probe with no version change: the server omits HEARTBEAT_KEY_DYN_VIEW and the
  // outstanding round is closed without starting a sweep.
  ASSERT_EQ(catalogGetExpiredViews(pCtg, 200, &views, &num, &dynVer), TSDB_CODE_SUCCESS);
  ASSERT_EQ(num, 1u);
  ASSERT_TRUE(pCtg->viewSweep.awaitingRsp);
  taosMemoryFree(views);
  taosMemoryFree(dynVer);
  views = NULL;
  dynVer = NULL;
  ASSERT_EQ(catalogViewSweepOnHbRspDone(pCtg, 200, false), TSDB_CODE_SUCCESS);
  ASSERT_FALSE(pCtg->viewSweep.awaitingRsp);
  ASSERT_FALSE(pCtg->viewSweep.hasPending);

  // A lost response is recovered by the timeout: the same view is sent again.
  ASSERT_EQ(catalogGetExpiredViews(pCtg, 201, &views, &num, &dynVer), TSDB_CODE_SUCCESS);
  ASSERT_EQ(num, 1u);
  taosMemoryFree(views);
  taosMemoryFree(dynVer);
  views = NULL;
  dynVer = NULL;
  pCtg->viewSweep.sentMsec -= (CTG_VIEW_HB_RSP_TIMEOUT_MS + 1000);
  ASSERT_EQ(catalogGetExpiredViews(pCtg, 202, &views, &num, &dynVer), TSDB_CODE_SUCCESS);
  ASSERT_EQ(num, 1u);
  ASSERT_EQ(pCtg->viewSweep.sentReqId, 202);
  taosMemoryFree(views);
  taosMemoryFree(dynVer);
  views = NULL;
  dynVer = NULL;

  // A heartbeat failure drops the outstanding round; the batch is re-sent.
  ASSERT_EQ(catalogViewSweepOnHbError(pCtg), TSDB_CODE_SUCCESS);
  ASSERT_FALSE(pCtg->viewSweep.awaitingRsp);
  ASSERT_EQ(catalogGetExpiredViews(pCtg, 203, &views, &num, &dynVer), TSDB_CODE_SUCCESS);
  ASSERT_EQ(num, 1u);
  taosMemoryFree(views);
  taosMemoryFree(dynVer);
  views = NULL;
  dynVer = NULL;

  // A response for another request id is ignored and does not verify anything.
  ASSERT_EQ(catalogApplyViewHbVersion(pCtg, &svrVer, 204), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(pCtg->viewSweep.awaitingRsp);
  ASSERT_FALSE(pCtg->viewSweep.hasPending);
  ASSERT_EQ(ctgTestLoadDynViewVer(pCtg), 0);

  // The matching response starts the sweep; the version is not committed yet.
  ASSERT_EQ(catalogApplyViewHbVersion(pCtg, &svrVer, 203), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(pCtg->viewSweep.hasPending);
  ASSERT_EQ(ctgTestLoadDynViewVer(pCtg), 0);

  // The next round only visits the remaining empty slots; they are verified locally
  // and the sweep commits without needing another response.
  ASSERT_EQ(catalogGetExpiredViews(pCtg, 205, &views, &num, &dynVer), TSDB_CODE_SUCCESS);
  ASSERT_EQ(num, 0u);
  taosMemoryFree(views);
  taosMemoryFree(dynVer);
  ASSERT_EQ(ctgTestLoadDynViewVer(pCtg), (int64_t)svrVer.dynViewVer);

  catalogDestroy();
}

class CtgExtSourceRefreshTest : public testing::Test {
 protected:
  void SetUp() override {
    enqueueStub.set(ctgEnqueue, enqueueImmediately);
    tstrncpy(source.source_name, "refresh_oracle", sizeof(source.source_name));
    source.type = EXT_SOURCE_ORACLE;
    source.port = 1521;
    source.meta_version = 1;
    source.create_time = 1000;
    tstrncpy(source.host, "localhost", sizeof(source.host));
    tstrncpy(source.database, "test", sizeof(source.database));

    auto* msg = static_cast<SCtgUpdateExtSourceMsg*>(taosMemoryCalloc(1, sizeof(SCtgUpdateExtSourceMsg)));
    ASSERT_NE(msg, nullptr);
    msg->pCtg = &catalog;
    msg->sourceRsp = source;
    tstrncpy(msg->sourceName, source.source_name, sizeof(msg->sourceName));
    SCtgCacheOperation operation = {};
    operation.data = msg;
    ASSERT_EQ(ctgOpUpdateExtSource(&operation), TSDB_CODE_SUCCESS);
  }

  void TearDown() override { ctgDestroyExtSourceCache(&catalog); }

  static int32_t enqueueImmediately(SCatalog*, SCtgCacheOperation* operation, bool*) {
    int32_t code = ctgOpReplaceExtSourceCache(operation);
    taosMemoryFree(operation);
    return code;
  }

  SExtSourceCacheEntry* entry() {
    auto** cached = static_cast<SExtSourceCacheEntry**>(
        taosHashGet(catalog.pExtSourceHash, source.source_name, strlen(source.source_name)));
    return cached ? *cached : nullptr;
  }

  void replace(bool includeSource = true) {
    SArray* sources = taosArrayInit(1, sizeof(source));
    ASSERT_NE(sources, nullptr);
    if (includeSource && taosArrayPush(sources, &source) == nullptr) {
      taosArrayDestroy(sources);
      FAIL() << "failed to construct external source snapshot";
    }
    int32_t code = ctgReplaceExtSourceCacheEnqueue(&catalog, ++globalVer, sources);
    taosArrayDestroy(sources);
    ASSERT_EQ(code, TSDB_CODE_SUCCESS);
    ASSERT_EQ(atomic_load_64(&catalog.extSrcGlobalVer), globalVer);
  }

  void disableClause(EExtClauseKind clause) {
    SExtCapDemoteSpec spec = {};
    spec.kind = EXT_DEMOTE_KIND_CLAUSE;
    spec.reasonCode = EXT_DEMOTE_REASON_USER_FORCED;
    spec.detail.clauseKind = clause;
    ASSERT_EQ(extCapDemoteApply(&entry()->capability, &spec), TSDB_CODE_SUCCESS);
  }

  bool clauseDisabled(EExtClauseKind clause) {
    return capDisabled(&entry()->capability, nullptr, EXT_DEMOTE_KIND_CLAUSE, &clause);
  }

  Stub enqueueStub;
  SCatalog catalog = {};
  SGetExtSourceRsp source = {};
  int64_t globalVer = 0;
};

class CtgExtSourceApiLockTest : public CtgExtSourceRefreshTest {
 protected:
  void SetUp() override {
    CtgExtSourceRefreshTest::SetUp();
    gCtgMgmt.exit = false;
    tsFederatedQueryEnable = true;

    // This fixture has no other catalog readers. Count holds at the cache access and at the
    // synchronous enqueue, without starting a writer that could deadlock the test itself.
    enqueueStub.set(ctgReleaseExtSource, +[](SCatalog* ctg, SHashObj* hash, void* handle) {
      EXPECT_EQ(atomic_load_32(&gCtgMgmt.lock), 1);
      taosHashRelease(hash, handle);
      taosRUnLockLatch(&ctg->extHashLatch);
    });
    enqueueStub.set(ctgEnqueue, +[](SCatalog*, SCtgCacheOperation* op, bool*) {
      EXPECT_EQ(atomic_load_32(&gCtgMgmt.lock), 1);
      EXPECT_EQ(op->opId, CTG_OP_UPDATE_EXT_CAPABILITY);
      EXPECT_TRUE(op->syncOp);
      int32_t code = ctgOpUpdateExtCap(op);
      taosMemoryFree(op);
      return code;
    });
  }

  void TearDown() override {
    EXPECT_EQ(atomic_load_32(&gCtgMgmt.lock), 0);
    gCtgMgmt.exit = savedExit;
    tsFederatedQueryEnable = savedFederated;
    CtgExtSourceRefreshTest::TearDown();
  }

 private:
  bool savedExit = gCtgMgmt.exit;
  bool savedFederated = tsFederatedQueryEnable;
};

TEST_F(CtgExtSourceApiLockTest, syncLookupReadsCachedSourceAndPropagatesFetchFailure) {
  enqueueStub.set(ctgGetExtSourceFromMnode,
                  +[](SCatalog*, SRequestConnInfo*, const char* name, SGetExtSourceRsp*, SCtgTask*) -> int32_t {
                    EXPECT_STREQ(name, "unknown");
                    return TSDB_CODE_RPC_BROKEN_LINK;
                  });
  SRequestConnInfo conn = {};
  SExtSourceInfo* info = nullptr;
  ASSERT_EQ(catalogSyncGetExtSourceInfo(&catalog, &conn, source.source_name, &info), TSDB_CODE_SUCCESS);
  ASSERT_NE(info, nullptr);
  EXPECT_STREQ(info->host, source.host);
  EXPECT_EQ(info->port, source.port);
  EXPECT_EQ(info->meta_version, source.meta_version);
  extCapDestroy(&info->capability);
  taosMemoryFreeClear(info);

  EXPECT_EQ(catalogSyncGetExtSourceInfo(&catalog, &conn, "unknown", &info), TSDB_CODE_RPC_BROKEN_LINK);
  EXPECT_EQ(info, nullptr);
}

TEST_F(CtgExtSourceApiLockTest, restoreClearsCachedDemotionsAndAcceptsMissingSource) {
  ASSERT_NE(entry(), nullptr);
  ASSERT_NO_FATAL_FAILURE(disableClause(EXT_CLAUSE_FILTER));
  ASSERT_TRUE(clauseDisabled(EXT_CLAUSE_FILTER));
  ASSERT_EQ(catalogRestoreExtSourceCapabilities(&catalog, source.source_name), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(clauseDisabled(EXT_CLAUSE_FILTER));
  EXPECT_EQ(catalogRestoreExtSourceCapabilities(&catalog, "unknown"), TSDB_CODE_SUCCESS);
  EXPECT_EQ(catalogRestoreExtSourceCapabilities(nullptr, source.source_name), TSDB_CODE_CTG_INVALID_INPUT);
}

TEST_F(CtgExtSourceRefreshTest, preservesDisabledPushdownAcrossHeartbeat) {
  ASSERT_NE(entry(), nullptr);
  const EExtClauseKind clauses[] = {EXT_CLAUSE_FILTER, EXT_CLAUSE_PROJECTION, EXT_CLAUSE_AGG,
                                   EXT_CLAUSE_ORDER, EXT_CLAUSE_LIMIT, EXT_CLAUSE_JOIN};
  for (auto clause : clauses) {
    ASSERT_NO_FATAL_FAILURE(disableClause(clause));
  }
  int64_t loadedAtMs = entry()->capability.loadedAtMs;
  SHashObj* dbHash = entry()->pDbHash;
  SHashObj* disabledClauses = entry()->capability.disabledClauses;

  const int64_t fetchedTimes[] = {0, 123};
  for (auto fetchedAt : fetchedTimes) {
    entry()->capFetchedAt = fetchedAt;
    ASSERT_NO_FATAL_FAILURE(replace());
    ASSERT_NE(entry(), nullptr);
    EXPECT_EQ(entry()->pDbHash, dbHash);
    EXPECT_EQ(entry()->capFetchedAt, fetchedAt);
    EXPECT_EQ(entry()->capability.loadedAtMs, loadedAtMs);
    EXPECT_EQ(entry()->capability.dialect, EXT_SQL_DIALECT_ORACLE);
    EXPECT_EQ(entry()->capability.disabledClauses, disabledClauses);
    for (auto clause : clauses) {
      EXPECT_TRUE(clauseDisabled(clause)) << "clause: " << clause;
    }
  }

  taosHashClear(entry()->capability.disabledClauses);
  ASSERT_NO_FATAL_FAILURE(replace());
  for (auto clause : clauses) {
    EXPECT_FALSE(clauseDisabled(clause)) << "clause: " << clause;
  }
}

TEST_F(CtgExtSourceRefreshTest, invalidatesCapabilitiesOnSourceVersionChange) {
  ASSERT_NO_FATAL_FAILURE(disableClause(EXT_CLAUSE_JOIN));
  entry()->capFetchedAt = 123;
  ++source.meta_version;

  ASSERT_NO_FATAL_FAILURE(replace());
  ASSERT_NE(entry(), nullptr);
  EXPECT_FALSE(clauseDisabled(EXT_CLAUSE_JOIN));
  EXPECT_EQ(entry()->capFetchedAt, 0);
  EXPECT_EQ(entry()->capability.loadedAtMs, 0);
}

TEST_F(CtgExtSourceRefreshTest, doesNotInheritStateAcrossSourceRecreate) {
  ASSERT_NO_FATAL_FAILURE(disableClause(EXT_CLAUSE_JOIN));
  entry()->capFetchedAt = 123;
  SHashObj* oldDbHash = entry()->pDbHash;

  // DROP + CREATE with identical settings: mnode restarts meta_version at 1 but
  // stamps a new create_time.  The heartbeat push only carries the recreated
  // source (no delete event), so the stale entry must not be treated as the
  // same instance and its demotions must not migrate to the new one.
  ++source.create_time;
  ASSERT_NO_FATAL_FAILURE(replace());
  ASSERT_NE(entry(), nullptr);
  EXPECT_NE(entry()->pDbHash, oldDbHash);
  EXPECT_FALSE(clauseDisabled(EXT_CLAUSE_JOIN));
  EXPECT_EQ(entry()->capFetchedAt, 0);
  EXPECT_EQ(entry()->capability.loadedAtMs, 0);
}

TEST_F(CtgExtSourceRefreshTest, simulatesOtherClientRecreateBetweenHeartbeats) {
  // Client A has the source cached and JOIN pushdown disabled locally.
  ASSERT_NO_FATAL_FAILURE(disableClause(EXT_CLAUSE_JOIN));
  entry()->capFetchedAt = 123;
  SHashObj* oldDbHash = entry()->pDbHash;

  // A routine heartbeat for the same instance must keep A's demotion.
  ASSERT_NO_FATAL_FAILURE(replace());
  ASSERT_TRUE(clauseDisabled(EXT_CLAUSE_JOIN));

  // While A is between heartbeats, client B drops and recreates the source
  // with an identical definition.  A's next heartbeat carries only the
  // recreated instance - meta_version is back to 1 and only create_time
  // differs, with no delete snapshot in between.
  ++source.create_time;
  ASSERT_NO_FATAL_FAILURE(replace());
  ASSERT_NE(entry(), nullptr);
  EXPECT_EQ(entry()->source.meta_version, 1);
  EXPECT_EQ(entry()->source.create_time, source.create_time);
  EXPECT_NE(entry()->pDbHash, oldDbHash);
  EXPECT_FALSE(clauseDisabled(EXT_CLAUSE_JOIN));
  EXPECT_EQ(entry()->capFetchedAt, 0);

  // State accumulated by the recreated instance still survives its own
  // refreshes, so the guard only drops cross-instance state.
  ASSERT_NO_FATAL_FAILURE(disableClause(EXT_CLAUSE_FILTER));
  entry()->capFetchedAt = 456;
  ASSERT_NO_FATAL_FAILURE(replace());
  ASSERT_NE(entry(), nullptr);
  EXPECT_FALSE(clauseDisabled(EXT_CLAUSE_JOIN));
  EXPECT_TRUE(clauseDisabled(EXT_CLAUSE_FILTER));
  EXPECT_EQ(entry()->capFetchedAt, 456);
}

TEST_F(CtgExtSourceRefreshTest, doesNotRestoreDemotionsAfterSourceRemoval) {
  ASSERT_NO_FATAL_FAILURE(disableClause(EXT_CLAUSE_JOIN));
  ASSERT_NO_FATAL_FAILURE(replace(false));
  EXPECT_EQ(entry(), nullptr);

  ASSERT_NO_FATAL_FAILURE(replace());
  ASSERT_NE(entry(), nullptr);
  EXPECT_FALSE(clauseDisabled(EXT_CLAUSE_JOIN));
  EXPECT_EQ(entry()->capFetchedAt, 0);
}

#ifdef INTEGRATION_TEST
TEST(intTest, autoCreateTableTest) {
  struct SCatalog *pCtg = NULL;

  TAOS *taos = taos_connect("localhost", "root", "taosdata", NULL, 0);
  ASSERT_TRUE(NULL != taos);

  (void)ctgdEnableDebug("api", true);
  (void)ctgdEnableDebug("meta", true);
  (void)ctgdEnableDebug("cache", true);
  (void)ctgdEnableDebug("lock", true);

  ctgTestExecQuery(taos, "drop database if exists db1", false, NULL);
  ctgTestExecQuery(taos, "create database db1", false, NULL);
  ctgTestExecQuery(taos, "create stable db1.st1 (ts timestamp, f1 int) tags(tg1 int)", false, NULL);
  ctgTestExecQuery(taos, "insert into db1.tb1 using db1.st1 tags(1) values(now, 1)", false, NULL);

  (void)ctgdGetOneHandle(&pCtg);

  while (true) {
    uint32_t n = ctgdGetClusterCacheNum(pCtg, CTG_DBG_META_NUM);
    if (2 != n) {
      taosMsleep(50);
    } else {
      break;
    }
  }

  uint64_t n = 0, m = 0;
  ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&n);

  ctgTestExecQuery(taos, "insert into db1.tb1 using db1.st1 tags(1) values(now, 2)", false, NULL);

  ctgTestExecQuery(taos, "insert into db1.tb1 values(now, 3)", false, NULL);

  taosMsleep(1000);
  ctgdGetStatNum("runtime.numOfOpDequeue", (void *)&m);

  ASSERT_EQ(n, m);

  ctgdEnableDebug("stopUpdate", true);
  ctgTestExecQuery(taos, "alter table db1.st1 add column f2 double", false, NULL);

  ctgdEnableDebug("stopUpdate", false);

  ctgTestExecQuery(taos, "insert into db1.tb1 (ts, f1) values(now, 4)", false, NULL);

  taos_close(taos);
}

#endif

int main(int argc, char **argv) {
  if (initTaskQueue() != TSDB_CODE_SUCCESS) {
    return 1;
  }

  testing::InitGoogleTest(&argc, argv);
  testing::UnitTest::GetInstance()->listeners().Append(new CatalogCleanupListener);
  int32_t code = RUN_ALL_TESTS();
  (void)cleanupTaskQueue();
  DestoryThreadLocalRegComp();
  DestroyRegexCache();
  return code;
}

#pragma GCC diagnostic pop

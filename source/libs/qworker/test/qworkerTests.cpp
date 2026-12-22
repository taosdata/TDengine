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
#include <vector>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wwrite-strings"
#pragma GCC diagnostic ignored "-Wunused-function"
#pragma GCC diagnostic ignored "-Wunused-variable"
#pragma GCC diagnostic ignored "-Wsign-compare"
#pragma GCC diagnostic ignored "-Wsign-compare"
#pragma GCC diagnostic ignored "-Wformat"
#pragma GCC diagnostic ignored "-Wint-to-pointer-cast"
#pragma GCC diagnostic ignored "-Wpointer-arith"
#include <addr_any.h>

#include "os.h"

#include "dataSinkMgt.h"
#include "executor.h"
#include "planner.h"
#include "qworker.h"
#include "qwInt.h"
#include "qwMsg.h"
#include "qwSubQPreproc.h"
#include "../../executor/inc/subqcacheInt.h"
#include "stub.h"
#include "taos.h"
#include "tdatablock.h"
#include "tdef.h"
#include "tglobal.h"
#include "thash.h"
#include "trpc.h"
#include "ttimer.h"
#include "tvariant.h"

extern "C" int32_t qwDropTaskCtx(QW_FPARAMS_DEF);
extern "C" int32_t qwIdleTestCheckInterval(SQWorker* mgmt);
extern "C" int32_t qwQuickRspFetchReq(QW_FPARAMS_DEF, SQWMsg* qwMsg,
                                      int32_t code);
extern "C" int32_t qwGetQueryResFromSink(QW_FPARAMS_DEF, SQWTaskCtx* ctx,
                                         int32_t* dataLen, int32_t* rawLen,
                                         void** rsp, SOutputData* output);
extern "C" int32_t qwProcessCQuery(QW_FPARAMS_DEF, SQWMsg* msg);
extern "C" int32_t qwProcessFetch(QW_FPARAMS_DEF, SQWMsg* msg);
extern "C" int32_t qwHandlePostPhaseEvents(QW_FPARAMS_DEF, int8_t phase,
                                           SQWPhaseInput* input, SQWPhaseOutput* output);
extern "C" int32_t qwHandlePrePhaseEvents(QW_FPARAMS_DEF, int8_t phase,
                                          SQWPhaseInput* input, SQWPhaseOutput* output);
extern "C" int32_t qwExecTask(QW_FPARAMS_DEF, SQWTaskCtx* ctx, bool* queryStop,
                              bool processOneBlock);

namespace {

#define qwtTestQueryQueueSize 1000000
#define qwtTestFetchQueueSize 1000000

bool qwtEnableLog = true;

int32_t qwtTestMaxExecTaskUsec = 2;
int32_t qwtTestReqMaxDelayUsec = 2;

int64_t  qwtTestQueryId = 0;
bool     qwtTestEnableSleep = true;
bool     qwtTestStop = false;
bool     qwtTestDeadLoop = false;
int32_t  qwtTestMTRunSec = 2;
int32_t  qwtTestPrintNum = 10000;
uint64_t qwtTestCaseIdx = 0;
uint64_t qwtTestCaseNum = 4;
bool     qwtTestCaseFinished = false;
tsem_t   qwtTestQuerySem;
tsem_t   qwtTestFetchSem;
int32_t  qwtTestQuitThreadNum = 0;

int32_t         qwtTestQueryQueueRIdx = 0;
int32_t         qwtTestQueryQueueWIdx = 0;
int32_t         qwtTestQueryQueueNum = 0;
SRWLatch        qwtTestQueryQueueLock = 0;
struct SRpcMsg *qwtTestQueryQueue[qwtTestQueryQueueSize] = {0};

int32_t         qwtTestFetchQueueRIdx = 0;
int32_t         qwtTestFetchQueueWIdx = 0;
int32_t         qwtTestFetchQueueNum = 0;
SRWLatch        qwtTestFetchQueueLock = 0;
struct SRpcMsg *qwtTestFetchQueue[qwtTestFetchQueueSize] = {0};

int32_t  qwtTestSinkBlockNum = 0;
int32_t  qwtTestSinkMaxBlockNum = 0;
bool     qwtTestSinkQueryEnd = false;
SRWLatch qwtTestSinkLock = 0;
int32_t  qwtTestSinkLastLen = 0;
int32_t  qwtTestDestroyTaskCount = 0;
int32_t  qwtTestPutDataBlockCount = 0;
int32_t  qwtCorrelationCloseCount = 0;
int32_t  qwtCorrelationCloseCode = TSDB_CODE_SUCCESS;
int32_t  qwtTestStreamExecTaskOptCount = 0;
int32_t  qwtQuickFetchReplyCount = 0;
int32_t  qwtQuickFetchSinkReadCount = 0;
SRpcMsg  qwtQuickFetchReply = {0};

SSubQueryMsg       qwtqueryMsg = {0};
SRpcMsg            qwtfetchRpc = {0};
SResFetchReq       qwtfetchMsg = {0};
SRpcMsg            qwtreadyRpc = {0};
SResReadyReq       qwtreadyMsg = {0};
SRpcMsg            qwtdropRpc = {0};
STaskDropReq       qwtdropMsg = {0};
SSchTasksStatusReq qwtstatusMsg = {0};

void qwtInitLogFile() {
  if (!qwtEnableLog) {
    return;
  }
  const char   *defaultLogFileNamePrefix = "taosdlog";
  const int32_t maxLogFileNum = 10;

  tsAsyncLog = 0;
  qDebugFlag = 159;
  strcpy(tsLogDir, TD_LOG_DIR_PATH);

  if (taosInitLog(defaultLogFileNamePrefix, maxLogFileNum, false) < 0) {
    printf("failed to open log file in directory:%s\n", tsLogDir);
  }
}

void qwtBuildQueryReqMsg(SRpcMsg *queryRpc) {
  qwtqueryMsg.queryId = htobe64(atomic_add_fetch_64(&qwtTestQueryId, 1));
  qwtqueryMsg.sId = htobe64(1);
  qwtqueryMsg.taskId = htobe64(1);
  qwtqueryMsg.msgLen = htonl(100);
  qwtqueryMsg.sqlLen = 0;
  queryRpc->msgType = TDMT_SCH_QUERY;
  queryRpc->pCont = &qwtqueryMsg;
  queryRpc->contLen = sizeof(SSubQueryMsg) + 100;
}

void qwtBuildFetchReqMsg(SResFetchReq *fetchMsg, SRpcMsg *fetchRpc) {
  fetchMsg->sId = htobe64(1);
  fetchMsg->queryId = htobe64(atomic_load_64(&qwtTestQueryId));
  fetchMsg->taskId = htobe64(1);
  fetchRpc->msgType = TDMT_SCH_FETCH;
  fetchRpc->pCont = fetchMsg;
  fetchRpc->contLen = sizeof(SResFetchReq);
}

int qwtBuildDropReqMsg(STaskDropReq *dropMsg, SRpcMsg *dropRpc) {
  dropMsg->sId = 1;
  dropMsg->queryId = atomic_load_64(&qwtTestQueryId);
  dropMsg->taskId = 1;
  
  int32_t msgSize = tSerializeSTaskDropReq(NULL, 0, dropMsg);
  if (msgSize < 0) {
    return terrno;
  }
  
  char *msg = (char*)taosMemoryCalloc(1, msgSize);
  if (NULL == msg) {
    return terrno;
  }
  
  if (tSerializeSTaskDropReq(msg, msgSize, dropMsg) < 0) {
    taosMemoryFree(msg);
    return terrno;
  }


  dropRpc->msgType = TDMT_SCH_DROP_TASK;
  dropRpc->pCont = msg;
  dropRpc->contLen = msgSize;

  return TSDB_CODE_SUCCESS;
}

void qwtInitMemPoolForTest() {
  if (NULL != gMemPoolHandle) {
    return;
  }

  SMemPoolCfg cfg = {0};
  cfg.reserveSize = 50 * 1048576ULL;
  cfg.jobQuota = &tsSingleQueryMaxMemorySize;
  cfg.chunkSize = 1048576;
  cfg.evicPolicy = E_EVICT_AUTO;
  ASSERT_EQ(0, taosMemPoolOpen((char *)"qworkerTest", &cfg, &gMemPoolHandle));
}

void *qwtInitTaskSession(SQWorker *mgmt, uint64_t sId, uint64_t qId, uint64_t cId, uint64_t tId, int32_t eId) {
  SQWTaskCtx *ctx = NULL;
  int32_t code = qwAddAcquireTaskCtx(mgmt, sId, qId, cId, tId, 0, eId, &ctx);
  EXPECT_EQ(0, code);
  if (code != 0 || NULL == ctx) {
    return NULL;
  }

  code = qwInitSession(mgmt, sId, qId, cId, tId, 0, eId, ctx, &ctx->memPoolSession);
  EXPECT_EQ(0, code);
  void *session = ctx->memPoolSession;
  qwReleaseTaskCtx(mgmt, ctx);
  return session;
}

int32_t qwtStringToPlan(const char *str, SSubplan **subplan) {
  *subplan = (SSubplan *)0x1;
  return 0;
}

int32_t qwtPutReqToFetchQueue(void *node, struct SRpcMsg *pMsg) {
  taosWLockLatch(&qwtTestFetchQueueLock);
  struct SRpcMsg *newMsg = (struct SRpcMsg *)taosMemoryCalloc(1, sizeof(struct SRpcMsg));
  if (NULL == newMsg) {
    printf("malloc failed");
    TD_ALWAYS_ASSERT(0);
  }
  (void)memcpy(newMsg, pMsg, sizeof(struct SRpcMsg));
  qwtTestFetchQueue[qwtTestFetchQueueWIdx++] = newMsg;
  if (qwtTestFetchQueueWIdx >= qwtTestFetchQueueSize) {
    qwtTestFetchQueueWIdx = 0;
  }

  qwtTestFetchQueueNum++;

  if (qwtTestFetchQueueWIdx == qwtTestFetchQueueRIdx) {
    printf("Fetch queue is full");
    TD_ALWAYS_ASSERT(0);
  }
  taosWUnLockLatch(&qwtTestFetchQueueLock);

  if (tsem_post(&qwtTestFetchSem) < 0) {
    printf("tsem_post failed, errno:%d", errno);
    TD_ALWAYS_ASSERT(0);
  }

  return 0;
}

int32_t qwtPutReqToQueue(void *node, EQueueType qtype, struct SRpcMsg *pMsg) {
  taosWLockLatch(&qwtTestQueryQueueLock);
  struct SRpcMsg *newMsg = (struct SRpcMsg *)taosMemoryCalloc(1, sizeof(struct SRpcMsg));
  if (NULL == newMsg) {
    printf("malloc failed");
    TD_ALWAYS_ASSERT(0);
  }
  (void)memcpy(newMsg, pMsg, sizeof(struct SRpcMsg));
  qwtTestQueryQueue[qwtTestQueryQueueWIdx++] = newMsg;
  if (qwtTestQueryQueueWIdx >= qwtTestQueryQueueSize) {
    qwtTestQueryQueueWIdx = 0;
  }

  qwtTestQueryQueueNum++;

  if (qwtTestQueryQueueWIdx == qwtTestQueryQueueRIdx) {
    printf("query queue is full");
    TD_ALWAYS_ASSERT(0);
  }
  taosWUnLockLatch(&qwtTestQueryQueueLock);

  if (tsem_post(&qwtTestQuerySem) < 0) {
    printf("tsem_post failed, errno:%d", errno);
    TD_ALWAYS_ASSERT(0);
  }

  return 0;
}

void qwtSendReqToDnode(void *pVnode, struct SEpSet *epSet, struct SRpcMsg *pReq) {}

int qwtRpcSendResponse(const SRpcMsg *pRsp) {
  int32_t code = 0;
  switch (pRsp->msgType) {
    case TDMT_SCH_QUERY_RSP:
    case TDMT_SCH_MERGE_QUERY_RSP: {
      SQueryTableRsp *rsp = (SQueryTableRsp *)pRsp->pCont;

      if (pRsp->code) {
        code = qwtBuildDropReqMsg(&qwtdropMsg, &qwtdropRpc);
        if (code) {
          TD_ALWAYS_ASSERT(0);
          return code;
        }
        code = qwtPutReqToFetchQueue((void *)0x1, &qwtdropRpc);
        if (code) {
          TD_ALWAYS_ASSERT(0);
          return code;
        }
      }

      rpcFreeCont(rsp);
      break;
    }
    case TDMT_SCH_FETCH_RSP:
    case TDMT_SCH_MERGE_FETCH_RSP: {
      SRetrieveTableRsp *rsp = (SRetrieveTableRsp *)pRsp->pCont;

      if (0 == pRsp->code && 0 == rsp->completed) {
        qwtBuildFetchReqMsg(&qwtfetchMsg, &qwtfetchRpc);
        code = qwtPutReqToFetchQueue((void *)0x1, &qwtfetchRpc);
        if (code) {
          TD_ALWAYS_ASSERT(0);
          return code;
        }
        rpcFreeCont(rsp);
        return code;
      }

      code = qwtBuildDropReqMsg(&qwtdropMsg, &qwtdropRpc);
      if (code) {
        TD_ALWAYS_ASSERT(0);
        return code;
      }
      code = qwtPutReqToFetchQueue((void *)0x1, &qwtdropRpc);
      if (code) {
        TD_ALWAYS_ASSERT(0);
        return code;
      }
      rpcFreeCont(rsp);

      break;
    }
    case TDMT_SCH_DROP_TASK_RSP: {
      STaskDropRsp *rsp = (STaskDropRsp *)pRsp->pCont;
      rpcFreeCont(rsp);

      qwtTestCaseFinished = true;
      break;
    }
    default:
      break;
  }

  return code;
}

int32_t qwtCreateExecTask(void *tsdb, int32_t vgId, uint64_t taskId, struct SSubplan *pPlan, qTaskInfo_t *pTaskInfo,
                          DataSinkHandle *handle, int8_t compressResult, char* sql,
                        EOPTR_EXEC_MODEL model, SArray** subEndPoints) {
  qwtTestSinkBlockNum = 0;
  qwtTestSinkMaxBlockNum = taosRand() % 100 + 1;
  qwtTestSinkQueryEnd = false;

  *pTaskInfo = (qTaskInfo_t)((char *)qwtTestCaseIdx + 1);
  *handle = (DataSinkHandle)((char *)qwtTestCaseIdx + 2);

  ++qwtTestCaseIdx;

  return 0;
}

int32_t qwtExecTask(qTaskInfo_t tinfo, SSDataBlock **pRes, uint64_t *useconds) {
  int32_t endExec = 0;

  if (NULL == tinfo) {
    *pRes = NULL;
    *useconds = 0;
  } else {
    if (qwtTestSinkQueryEnd) {
      *pRes = NULL;
      *useconds = taosRand() % 10;
      return 0;
    }

    endExec = taosRand() % 5;

    int32_t runTime = 0;
    if (qwtTestEnableSleep && qwtTestMaxExecTaskUsec > 0) {
      runTime = taosRand() % qwtTestMaxExecTaskUsec;
    }

    if (qwtTestEnableSleep) {
      if (runTime) {
        taosUsleep(runTime);
      }
    }

    if (endExec) {
      *pRes = (SSDataBlock *)taosMemoryCalloc(1, sizeof(SSDataBlock));
      if (NULL == *pRes) {
        return terrno;
      }
      (*pRes)->info.rows = taosRand() % 1000 + 1;
    } else {
      *pRes = NULL;
      *useconds = taosRand() % 10;
    }
  }

  return 0;
}

void qwtSetTaskScalarExtraInfo(qTaskInfo_t tinfo) {}

const char* qwtGetExtErrMsg(qTaskInfo_t) { return nullptr; }

int32_t qwtExecTaskOptError(qTaskInfo_t tinfo, SArray* pResList, uint64_t* useconds, bool* hasMore,
                            SLocalFetch* pLocal, bool processOneBlock) {
  return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
}

int32_t qwtExecTaskOptOneBlock(qTaskInfo_t tinfo, SArray* pResList, uint64_t* useconds, bool* hasMore,
                               SLocalFetch* pLocal, bool processOneBlock) {
  SSDataBlock* pRes = (SSDataBlock*)taosMemoryCalloc(1, sizeof(SSDataBlock));
  if (NULL == pRes) {
    return terrno;
  }
  if (NULL == taosArrayPush(pResList, &pRes)) {
    taosMemoryFree(pRes);
    return terrno;
  }
  *hasMore = false;
  return TSDB_CODE_SUCCESS;
}

int32_t qwtExecTaskOptStreamLocalBlocks(qTaskInfo_t tinfo, SArray* pResList, uint64_t* useconds, bool* hasMore,
                                         SLocalFetch* pLocal, bool processOneBlock) {
  if (NULL == pLocal || !pLocal->directBlock || NULL == pLocal->putBlockFp) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  ++qwtTestStreamExecTaskOptCount;
  for (int32_t i = 0; i < 3; ++i) {
    SSDataBlock* pRes = (SSDataBlock*)taosMemoryCalloc(1, sizeof(SSDataBlock));
    if (NULL == pRes) {
      return terrno;
    }

    pRes->info.rows = 10;
    bool continueExec = true;
    int32_t code = pLocal->putBlockFp(pLocal->putBlockParam, pRes, &continueExec);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    if (!continueExec) {
      pLocal->continueExec = false;
      *hasMore = true;
      return TSDB_CODE_SUCCESS;
    }
  }

  *hasMore = false;
  return TSDB_CODE_SUCCESS;
}

int32_t qwtKillTask(qTaskInfo_t qinfo, int32_t rspCode) { return 0; }

void qwtDestroyTask(qTaskInfo_t qHandle) { ++qwtTestDestroyTaskCount; }

int32_t qwtPutDataBlock(DataSinkHandle handle, const SInputData *pInput, bool *pContinue) {
  if (NULL == handle || NULL == pInput || NULL == pContinue) {
    TD_ALWAYS_ASSERT(0);
  }

  taosMemoryFree((void *)pInput->pData);
  taosMemoryFree(pInput->pTask);

  taosWLockLatch(&qwtTestSinkLock);

  qwtTestSinkBlockNum++;

  if (qwtTestSinkBlockNum >= qwtTestSinkMaxBlockNum) {
    *pContinue = false;
  } else {
    *pContinue = true;
  }
  taosWUnLockLatch(&qwtTestSinkLock);

  return 0;
}

int32_t qwtPutDataBlockError(DataSinkHandle handle, const SInputData* pInput, bool* pContinue) {
  if (NULL == handle || NULL == pInput || NULL == pContinue) {
    TD_ALWAYS_ASSERT(0);
  }

  ++qwtTestPutDataBlockCount;
  taosMemoryFree((void*)pInput->pData);
  return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
}

void qwtEndPut(DataSinkHandle handle, uint64_t useconds) {
  if (NULL == handle) {
    TD_ALWAYS_ASSERT(0);
  }

  qwtTestSinkQueryEnd = true;
}

void qwtGetDataLength(DataSinkHandle handle, int64_t *pLen, bool *pQueryEnd) {
  static int32_t in = 0;

  if (in > 0) {
    TD_ALWAYS_ASSERT(0);
  }

  atomic_add_fetch_32(&in, 1);

  if (NULL == handle) {
    TD_ALWAYS_ASSERT(0);
  }

  taosWLockLatch(&qwtTestSinkLock);
  if (qwtTestSinkBlockNum > 0) {
    *pLen = taosRand() % 100 + 1;
    qwtTestSinkBlockNum--;
  } else {
    *pLen = 0;
  }
  qwtTestSinkLastLen = *pLen;
  taosWUnLockLatch(&qwtTestSinkLock);

  *pQueryEnd = qwtTestSinkQueryEnd;

  atomic_sub_fetch_32(&in, 1);
}

int32_t qwtGetDataBlock(DataSinkHandle handle, SOutputData *pOutput) {
  taosWLockLatch(&qwtTestSinkLock);
  if (qwtTestSinkLastLen > 0) {
    pOutput->numOfRows = taosRand() % 10 + 1;
    pOutput->compressed = 1;
    pOutput->queryEnd = qwtTestSinkQueryEnd;
    if (qwtTestSinkBlockNum == 0) {
      pOutput->bufStatus = DS_BUF_EMPTY;
    } else if (qwtTestSinkBlockNum <= qwtTestSinkMaxBlockNum * 0.5) {
      pOutput->bufStatus = DS_BUF_LOW;
    } else {
      pOutput->bufStatus = DS_BUF_FULL;
    }
    pOutput->useconds = taosRand() % 10 + 1;
    pOutput->precision = 1;
  } else if (qwtTestSinkLastLen == 0) {
    pOutput->numOfRows = 0;
    pOutput->compressed = 1;
    pOutput->pData = NULL;
    pOutput->queryEnd = qwtTestSinkQueryEnd;
    if (qwtTestSinkBlockNum == 0) {
      pOutput->bufStatus = DS_BUF_EMPTY;
    } else if (qwtTestSinkBlockNum <= qwtTestSinkMaxBlockNum * 0.5) {
      pOutput->bufStatus = DS_BUF_LOW;
    } else {
      pOutput->bufStatus = DS_BUF_FULL;
    }
    pOutput->useconds = taosRand() % 10 + 1;
    pOutput->precision = 1;
  } else {
    TD_ALWAYS_ASSERT(0);
  }
  taosWUnLockLatch(&qwtTestSinkLock);

  return 0;
}

void qwtDestroyDataSinker(DataSinkHandle handle) {}

void stubSetStringToPlan() {
  static Stub stub;
  stub.set(qStringToSubplan, qwtStringToPlan);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("qStringToSubplan", result);
#endif
#ifdef LINUX
    AddrAny                       any("libplanner.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^qStringToSubplan$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtStringToPlan);
    }
  }
}

void stubSetExecTask() {
  static Stub stub;
  stub.set(qExecTask, qwtExecTask);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("qExecTask", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^qExecTask$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtExecTask);
    }
  }
}

void stubSetExecTaskOptError() {
  static Stub stub;
  stub.set(setTaskScalarExtraInfo, qwtSetTaskScalarExtraInfo);
  stub.set(qExecTaskOpt, qwtExecTaskOptError);
  stub.set(qGetExtErrMsg, qwtGetExtErrMsg);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("setTaskScalarExtraInfo", result);
    for (const auto& f : result) {
      stub.set(f.second, qwtSetTaskScalarExtraInfo);
    }
    result.clear();
    any.get_func_addr("qExecTaskOpt", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^setTaskScalarExtraInfo$", result);
    for (const auto& f : result) {
      stub.set(f.second, qwtSetTaskScalarExtraInfo);
    }
    result.clear();
    any.get_global_func_addr_dynsym("^qExecTaskOpt$", result);
#endif
    for (const auto& f : result) {
      stub.set(f.second, qwtExecTaskOptError);
    }
    result.clear();
#ifdef WINDOWS
    any.get_func_addr("qGetExtErrMsg", result);
#endif
#ifdef LINUX
    any.get_global_func_addr_dynsym("^qGetExtErrMsg$", result);
#endif
    for (const auto& f : result) {
      stub.set(f.second, qwtGetExtErrMsg);
    }
  }
}

void stubSetExecTaskOptOneBlock() {
  static Stub stub;
  stub.set(setTaskScalarExtraInfo, qwtSetTaskScalarExtraInfo);
  stub.set(qExecTaskOpt, qwtExecTaskOptOneBlock);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("setTaskScalarExtraInfo", result);
    for (const auto& f : result) {
      stub.set(f.second, qwtSetTaskScalarExtraInfo);
    }
    result.clear();
    any.get_func_addr("qExecTaskOpt", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^setTaskScalarExtraInfo$", result);
    for (const auto& f : result) {
      stub.set(f.second, qwtSetTaskScalarExtraInfo);
    }
    result.clear();
    any.get_global_func_addr_dynsym("^qExecTaskOpt$", result);
#endif
    for (const auto& f : result) {
      stub.set(f.second, qwtExecTaskOptOneBlock);
    }
  }
}

void stubSetPutDataBlockError() {
  static Stub stub;
  stub.set(dsPutDataBlock, qwtPutDataBlockError);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("dsPutDataBlock", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^dsPutDataBlock$", result);
#endif
    for (const auto& f : result) {
      stub.set(f.second, qwtPutDataBlockError);
    }
  }
}

void stubSetCreateExecTask() {
  static Stub stub;
  stub.set(qCreateExecTask, qwtCreateExecTask);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("qCreateExecTask", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^qCreateExecTask$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtCreateExecTask);
    }
  }
}

void stubSetAsyncKillTask() {
  static Stub stub;
  stub.set(qAsyncKillTask, qwtKillTask);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("qAsyncKillTask", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^qAsyncKillTask$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtKillTask);
    }
  }
}

void stubSetDestroyTask() {
  static Stub stub;
  stub.set(qDestroyTask, qwtDestroyTask);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("qDestroyTask", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^qDestroyTask$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtDestroyTask);
    }
  }
}

void stubSetDestroyDataSinker() {
  static Stub stub;
  stub.set(dsDestroyDataSinker, qwtDestroyDataSinker);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("dsDestroyDataSinker", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^dsDestroyDataSinker$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtDestroyDataSinker);
    }
  }
}

void stubSetGetDataLength() {
  static Stub stub;
  stub.set(dsGetDataLength, qwtGetDataLength);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("dsGetDataLength", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^dsGetDataLength$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtGetDataLength);
    }
  }
}

void stubSetEndPut() {
  static Stub stub;
  stub.set(dsEndPut, qwtEndPut);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("dsEndPut", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^dsEndPut$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtEndPut);
    }
  }
}

void stubSetPutDataBlock() {
  static Stub stub;
  stub.set(dsPutDataBlock, qwtPutDataBlock);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("dsPutDataBlock", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^dsPutDataBlock$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtPutDataBlock);
    }
  }
}

void stubSetRpcSendResponse() {
  static Stub stub;
  stub.set(rpcSendResponse, qwtRpcSendResponse);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("rpcSendResponse", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^rpcSendResponse$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtRpcSendResponse);
    }
  }
}

void stubSetGetDataBlock() {
  static Stub stub;
  stub.set(dsGetDataBlock, qwtGetDataBlock);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("dsGetDataBlock", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^dsGetDataBlock$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtGetDataBlock);
    }
  }
}

void *queryThread(void *param) {
  SRpcMsg  queryRpc = {0};
  int32_t  code = 0;
  uint32_t n = 0;
  void    *mockPointer = (void *)0x1;
  void    *mgmt = param;

  while (!qwtTestStop) {
    qwtBuildQueryReqMsg(&queryRpc);
    (void)qWorkerProcessQueryMsg(mockPointer, mgmt, &queryRpc, 0); // ignore error
    if (qwtTestEnableSleep) {
      taosUsleep(taosRand() % 5);
    }
    if (++n % qwtTestPrintNum == 0) {
      printf("query:%d\n", n);
    }
  }

  return NULL;
}

void *fetchThread(void *param) {
  SRpcMsg      fetchRpc = {0};
  int32_t      code = 0;
  uint32_t     n = 0;
  void        *mockPointer = (void *)0x1;
  void        *mgmt = param;
  SResFetchReq fetchMsg = {0};

  while (!qwtTestStop) {
    qwtBuildFetchReqMsg(&fetchMsg, &fetchRpc);
    (void)qWorkerProcessFetchMsg(mockPointer, mgmt, &fetchRpc, 0); // ignore error
    if (qwtTestEnableSleep) {
      taosUsleep(taosRand() % 5);
    }
    if (++n % qwtTestPrintNum == 0) {
      printf("fetch:%d\n", n);
    }
  }

  return NULL;
}

void *dropThread(void *param) {
  SRpcMsg      dropRpc = {0};
  int32_t      code = 0;
  uint32_t     n = 0;
  void        *mockPointer = (void *)0x1;
  void        *mgmt = param;
  STaskDropReq dropMsg = {0};

  while (!qwtTestStop) {
    if (0 != qwtBuildDropReqMsg(&dropMsg, &dropRpc)) {
      break;
    }
    (void)qWorkerProcessDropMsg(mockPointer, mgmt, &dropRpc, 0); // ignore error

    if (qwtTestEnableSleep) {
      taosUsleep(taosRand() % 5);
    }
    if (++n % qwtTestPrintNum == 0) {
      printf("drop:%d\n", n);
    }
  }

  return NULL;
}

void *qwtclientThread(void *param) {
  int32_t  code = 0;
  uint32_t n = 0;
  void    *mgmt = param;
  void    *mockPointer = (void *)0x1;
  SRpcMsg  queryRpc = {0};

  taosSsleep(1);

  while (!qwtTestStop) {
    qwtTestCaseFinished = false;

    qwtBuildQueryReqMsg(&queryRpc);
    (void)qwtPutReqToQueue((void *)0x1, QUERY_QUEUE, &queryRpc); //ignore error

    while (!qwtTestCaseFinished) {
      taosUsleep(1);
    }

    if (++n % qwtTestPrintNum == 0) {
      printf("case run:%d\n", n);
    }
  }

  atomic_add_fetch_32(&qwtTestQuitThreadNum, 1);

  return NULL;
}

void *queryQueueThread(void *param) {
  void    *mockPointer = (void *)0x1;
  SRpcMsg *queryRpc = NULL;
  void    *mgmt = param;

  while (true) {
    tsem_wait(&qwtTestQuerySem);

    if (qwtTestStop && qwtTestQueryQueueNum <= 0 && qwtTestCaseFinished) {
      break;
    }

    taosWLockLatch(&qwtTestQueryQueueLock);
    if (qwtTestQueryQueueNum <= 0 || qwtTestQueryQueueRIdx == qwtTestQueryQueueWIdx) {
      printf("query queue is empty\n");
      TD_ALWAYS_ASSERT(0);
    }

    queryRpc = qwtTestQueryQueue[qwtTestQueryQueueRIdx++];

    if (qwtTestQueryQueueRIdx >= qwtTestQueryQueueSize) {
      qwtTestQueryQueueRIdx = 0;
    }

    qwtTestQueryQueueNum--;
    taosWUnLockLatch(&qwtTestQueryQueueLock);

    if (qwtTestEnableSleep && qwtTestReqMaxDelayUsec > 0) {
      int32_t delay = taosRand() % qwtTestReqMaxDelayUsec;

      if (delay) {
        taosUsleep(delay);
      }
    }

    if (TDMT_SCH_QUERY == queryRpc->msgType) {
      (void)qWorkerProcessQueryMsg(mockPointer, mgmt, queryRpc, 0); //ignore error
    } else if (TDMT_SCH_QUERY_CONTINUE == queryRpc->msgType) {
      (void)qWorkerProcessCQueryMsg(mockPointer, mgmt, queryRpc, 0); //ignore error
    } else {
      printf("unknown msg in query queue, type:%d\n", queryRpc->msgType);
      TD_ALWAYS_ASSERT(0);
    }

    taosMemoryFree(queryRpc);

    if (qwtTestStop && qwtTestQueryQueueNum <= 0 && qwtTestCaseFinished) {
      break;
    }
  }

  atomic_add_fetch_32(&qwtTestQuitThreadNum, 1);

  return NULL;
}

void *fetchQueueThread(void *param) {
  void    *mockPointer = (void *)0x1;
  SRpcMsg *fetchRpc = NULL;
  void    *mgmt = param;

  while (true) {
    tsem_wait(&qwtTestFetchSem);

    if (qwtTestStop && qwtTestFetchQueueNum <= 0 && qwtTestCaseFinished) {
      break;
    }

    taosWLockLatch(&qwtTestFetchQueueLock);
    if (qwtTestFetchQueueNum <= 0 || qwtTestFetchQueueRIdx == qwtTestFetchQueueWIdx) {
      printf("Fetch queue is empty\n");
      TD_ALWAYS_ASSERT(0);
    }

    fetchRpc = qwtTestFetchQueue[qwtTestFetchQueueRIdx++];

    if (qwtTestFetchQueueRIdx >= qwtTestFetchQueueSize) {
      qwtTestFetchQueueRIdx = 0;
    }

    qwtTestFetchQueueNum--;
    taosWUnLockLatch(&qwtTestFetchQueueLock);

    if (qwtTestEnableSleep && qwtTestReqMaxDelayUsec > 0) {
      int32_t delay = taosRand() % qwtTestReqMaxDelayUsec;

      if (delay) {
        taosUsleep(delay);
      }
    }

    switch (fetchRpc->msgType) {
      case TDMT_SCH_FETCH:
      case TDMT_SCH_MERGE_FETCH:
        (void)qWorkerProcessFetchMsg(mockPointer, mgmt, fetchRpc, 0); //ignore error
        break;
      case TDMT_SCH_CANCEL_TASK:
        //qWorkerProcessCancelMsg(mockPointer, mgmt, fetchRpc, 0);
        break;
      case TDMT_SCH_DROP_TASK:
        (void)qWorkerProcessDropMsg(mockPointer, mgmt, fetchRpc, 0); //ignore error
        break;
      case TDMT_SCH_TASK_NOTIFY:
        (void)qWorkerProcessNotifyMsg(mockPointer, mgmt, fetchRpc, 0); //ignore error
        break;
      default:
        printf("unknown msg type:%d in fetch queue", fetchRpc->msgType);
        TD_ALWAYS_ASSERT(0);
        break;
    }

    taosMemoryFree(fetchRpc);

    if (qwtTestStop && qwtTestFetchQueueNum <= 0 && qwtTestCaseFinished) {
      break;
    }
  }

  atomic_add_fetch_32(&qwtTestQuitThreadNum, 1);

  return NULL;
}

int32_t qwtQuickFetchEmptySink(QW_FPARAMS_DEF, SQWTaskCtx* ctx,
                               int32_t* dataLen, int32_t* rawLen, void** rsp,
                               SOutputData* output) {
  ++qwtQuickFetchSinkReadCount;
  *dataLen = 0;
  *rawLen = 0;
  *rsp = nullptr;
  *output = {};
  return TSDB_CODE_SUCCESS;
}

int32_t qwtCaptureQuickFetchReply(const SRpcMsg* rsp) {
  ++qwtQuickFetchReplyCount;
  qwtQuickFetchReply = *rsp;
  rpcFreeCont(rsp->pCont);
  qwtQuickFetchReply.pCont = nullptr;
  return TSDB_CODE_SUCCESS;
}

void qwtCheckQuickFetchExecutionError(bool pending) {
  SQWorker mgmt = {0};
  mgmt.ctxHash = taosHashInit(1,
                              taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                              false, HASH_NO_LOCK);
  ASSERT_NE(nullptr, mgmt.ctxHash);
  uint64_t qId = 1, cId = 2, tId = 3;
  int32_t eId = 4;
  char key[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(key, qId, cId, tId, eId);
  SQWTaskCtx ctx = {0};
  ctx.sinkHandle = (DataSinkHandle)0x1;
  ctx.fetchMsgType = TDMT_SCH_MERGE_FETCH;
  ctx.dataConnInfo.handle = (void*)0x2;
  if (pending) {
    QW_SET_EVENT_RECEIVED(&ctx, QW_EVENT_FETCH);
  }
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            taosHashPut(mgmt.ctxHash, key, sizeof(key), &ctx, sizeof(ctx)));

  Stub stub;
  stub.set(qwGetQueryResFromSink, qwtQuickFetchEmptySink);
  stub.set(rpcSendResponse, qwtCaptureQuickFetchReply);
  qwtQuickFetchReplyCount = 0;
  qwtQuickFetchSinkReadCount = 0;
  qwtQuickFetchReply = {};
  int32_t savedPolicy = tsQueryRspPolicy;
  tsQueryRspPolicy = QUERY_RSP_POLICY_QUICK;
  SQWMsg msg = {0};
  EXPECT_EQ(pending ? TSDB_CODE_SUCCESS : TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR,
            qwQuickRspFetchReq(&mgmt, 5, qId, cId, tId, 0, eId, &msg,
                               TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR));
  EXPECT_EQ(0, qwtQuickFetchSinkReadCount);
  EXPECT_EQ(pending ? 1 : 0, qwtQuickFetchReplyCount);
  if (pending) {
    EXPECT_EQ(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR, qwtQuickFetchReply.code);
    EXPECT_EQ(TDMT_SCH_MERGE_FETCH_RSP, qwtQuickFetchReply.msgType);
    EXPECT_EQ(ctx.dataConnInfo.handle, qwtQuickFetchReply.info.handle);
    auto* stored = static_cast<SQWTaskCtx*>(
        taosHashGet(mgmt.ctxHash, key, sizeof(key)));
    EXPECT_TRUE(QW_EVENT_PROCESSED(stored, QW_EVENT_FETCH));
    EXPECT_EQ(0, stored->inQuickFetch);
  }
  tsQueryRspPolicy = savedPolicy;
  taosHashCleanup(mgmt.ctxHash);
}

}  // namespace

namespace {
struct SubquerySink {
  int blocksRead = 0;
  bool available = true;
};

struct SubqueryReply {
  int calls = 0;
  int code = 0;
  int value = 0;
  bool completed = false;
};

class SubqueryFetchTest : public testing::Test {
 protected:
  void SetUp() override {
    stub.set(dsGetDataLength, +[](DataSinkHandle handle, int64_t* len, int64_t* rawLen, bool* end) {
      auto* sink = static_cast<SubquerySink*>(handle);
      *len = *rawLen = sink->available ? 1 : 0;
      *end = false;
    });
    stub.set(dsGetDataBlock, +[](DataSinkHandle handle, SOutputData* output) -> int32_t {
      auto* sink = static_cast<SubquerySink*>(handle);
      output->pData[0] = ++sink->blocksRead;
      output->queryEnd = sink->blocksRead == 2;
      output->bufStatus = output->queryEnd ? DS_BUF_EMPTY : DS_BUF_FULL;
      output->numOfRows = 1;
      return 0;
    });
    stub.set(dsDestroyDataSinker, qwtDestroyDataSinker);
    stub.set(qwUpdateTaskStatus, +[](QW_FPARAMS_DEF, int8_t, bool) -> int32_t { return 0; });
    stub.set(qwBuildAndSendFetchRsp, +[](SQWTaskCtx* ctx, int32_t, SRpcHandleInfo* conn, void* msg,
                                          int32_t len, int32_t code) -> int32_t {
      auto* reply = static_cast<SubqueryReply*>(conn->handle);
      ++reply->calls;
      reply->code = code;
      if (msg && len > 0) {
        auto* rsp = static_cast<SRetrieveTableRsp*>(msg);
        reply->value = rsp->data[len - 1];
        reply->completed = rsp->completed;
      }
      qwFreeFetchRsp(ctx, msg);
      return 0;
    });
    savedPolicy = tsQueryRspPolicy;
    tsQueryRspPolicy = QUERY_RSP_POLICY_QUICK;
    mgmt.ctxHash = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    ASSERT_NE(nullptr, mgmt.ctxHash);
    ASSERT_EQ(0, qwAddTaskCtx(&mgmt, 0, 1, 2, 3, 0, 4));
    ASSERT_EQ(0, qwGetTaskCtx(&mgmt, 0, 1, 2, 3, 0, 4, &ctx));
    ctx->subQuery = ctx->queryRsped = true;
    ctx->subQType = E_SUB_QUERY_COLUMN;
    ctx->sinkHandle = &sink;
  }

  void TearDown() override {
    if (ctx) qwFreeTaskCtx(&mgmt, 0, 1, 2, 3, 0, 4, ctx);
    taosHashCleanup(mgmt.ctxHash);
    tsQueryRspPolicy = savedPolicy;
  }

  void fetch(uint64_t task, uint64_t index, SubqueryReply& reply) {
    SResFetchReq req = {};
    req.srcTaskId = task;
    req.blockIdx = index;
    SQWMsg msg = {};
    msg.msgType = TDMT_SCH_FETCH;
    msg.req = &req;
    msg.connInfo.handle = &reply;
    ASSERT_EQ(0, qwProcessFetch(&mgmt, 0, 1, 2, 3, 0, 4, &msg));
  }

  SQWorker mgmt = {};
  SQWTaskCtx* ctx = nullptr;
  Stub stub;
  SubquerySink sink;
  int32_t savedPolicy = 0;
};

TEST_F(SubqueryFetchTest, sameConsumerReplaysEachBlockAfterRetry) {
  SubqueryReply original, retry, terminal;
  fetch(11, 0, original);
  ASSERT_EQ(1, original.value);
  fetch(11, 0, retry);
  EXPECT_EQ(1, retry.value);
  EXPECT_FALSE(retry.completed);
  fetch(11, 1, terminal);
  EXPECT_EQ(2, terminal.value);
  EXPECT_TRUE(terminal.completed);
  ASSERT_EQ(nullptr, ctx->sinkHandle);

  for (uint64_t task : {11, 22}) {
    SubqueryReply first, last;
    fetch(task, 0, first);
    fetch(task, 1, last);
    EXPECT_EQ(1, first.calls);
    EXPECT_EQ(1, first.value);
    EXPECT_FALSE(first.completed);
    EXPECT_EQ(1, last.calls);
    EXPECT_EQ(2, last.value);
    EXPECT_TRUE(last.completed);
  }
  EXPECT_EQ(2, sink.blocksRead);
  EXPECT_EQ(2, taosArrayGetSize(ctx->subQRes.rspList));
  SubqueryReply pastEnd;
  fetch(11, 2, pastEnd);
  EXPECT_EQ(1, pastEnd.calls);
  EXPECT_EQ(TSDB_CODE_QRY_INVALID_INPUT, pastEnd.code);
}

TEST_F(SubqueryFetchTest, pendingBlockAnswersOriginalRetryAndOtherConsumer) {
  sink.available = false;
  SubqueryReply first, retry, other;
  fetch(11, 0, first);
  fetch(11, 0, retry);
  fetch(22, 0, other);
  SQWMsg msg = {};
  sink.available = true;
  ASSERT_EQ(0, qwQuickRspFetchReq(&mgmt, 0, 1, 2, 3, 0, 4, &msg, 0));
  for (auto* reply : {&first, &retry, &other}) {
    EXPECT_EQ(1, reply->calls);
    EXPECT_EQ(1, reply->value);
  }
  EXPECT_EQ(1, sink.blocksRead);
  SubqueryReply next;
  fetch(22, 1, next);
  EXPECT_EQ(2, next.value);
  EXPECT_TRUE(next.completed);
}

TEST_F(SubqueryFetchTest, pendingReadersReceiveProducerError) {
  sink.available = false;
  SubqueryReply first, other;
  fetch(11, 0, first);
  fetch(22, 0, other);
  SQWMsg msg = {};
  ASSERT_EQ(0, qwQuickRspFetchReq(&mgmt, 0, 1, 2, 3, 0, 4, &msg, TSDB_CODE_OUT_OF_MEMORY));
  EXPECT_EQ(1, first.calls);
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, first.code);
  EXPECT_EQ(1, other.calls);
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, other.code);
}


// Exercise the real phase transitions while controlling the sink EOF and the
// point at which a running continuation reads the sink flags.
class QwSinkLifecycleTest : public testing::Test {
 protected:
  void SetUp() override {
    worker.ctxHash = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                                 false, HASH_ENTRY_LOCK);
    ASSERT_NE(nullptr, worker.ctxHash);
    uint64_t qId = 1, cId = 2, tId = 3;
    int32_t eId = 4;
    char key[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {};
    QW_SET_QTID(key, qId, cId, tId, eId);
    SQWTaskCtx initial = {};
    initial.phase = QW_PHASE_POST_QUERY;
    initial.queryRsped = true;
    initial.queryGotData = true;
    initial.queryExecDone = true;
    initial.sinkHandle = &worker;
    ASSERT_EQ(0, taosHashPut(worker.ctxHash, key, sizeof(key), &initial, sizeof(initial)));
    ctx = static_cast<SQWTaskCtx*>(taosHashGet(worker.ctxHash, key, sizeof(key)));
    ASSERT_NE(nullptr, ctx);
    active = this;
    stub.set(dsGetSinkFlags, ReadFlags);
    stub.set(dsDestroyDataSinker, DestroySink);
    stub.set(qwGetQueryResFromSink, FetchResult);
    stub.set(rpcSendResponse, SendResponse);
  }

  void TearDown() override {
    active = nullptr;
    taosHashCleanup(worker.ctxHash);
  }

  int32_t Fetch() {
    SQWMsg msg = {};
    msg.msgType = TDMT_SCH_MERGE_FETCH;
    return qwProcessFetch(&worker, 5, 1, 2, 3, 0, 4, &msg);
  }

  int32_t Continue() {
    SQWMsg msg = {};
    return qwProcessCQuery(&worker, 5, 1, 2, 3, 0, 4, &msg);
  }

  static int32_t ReadFlags(DataSinkHandle handle, uint64_t* flags) {
    auto* self = active;
    ++self->flagReads;
    std::unique_lock<std::mutex> lock(self->mutex);
    self->readingFlags = true;
    self->changed.notify_all();
    if (self->pauseFlags && !self->changed.wait_for(
            lock, std::chrono::seconds(5), [self] { return self->resumeFlags; })) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    *flags = 0;
    return TSDB_CODE_SUCCESS;
  }

  static void DestroySink(DataSinkHandle handle) {
    auto* self = active;
    if (QW_QUERY_RUNNING(self->ctx) || QW_FETCH_RUNNING(self->ctx) ||
        QW_QUICK_FETCH_RUNNING(self->ctx)) {
      self->releasedWhileRunning = true;
    }
    ++self->sinkReleases;
  }

  static int32_t FetchResult(QW_FPARAMS_DEF, SQWTaskCtx* ctx, int32_t* dataLen,
                             int32_t* rawLen, void** rsp, SOutputData* output) {
    *rsp = rpcMallocCont(sizeof(SRetrieveTableRsp));
    if (*rsp == nullptr) {
      return terrno;
    }
    memset(*rsp, 0, sizeof(SRetrieveTableRsp));
    *dataLen = 0;
    *rawLen = 0;
    *output = {};
    output->bufStatus = DS_BUF_EMPTY;
    output->queryEnd = active->completed;
    return TSDB_CODE_SUCCESS;
  }

  static int32_t SendResponse(const SRpcMsg* rsp) {
    rpcFreeCont(rsp->pCont);
    return TSDB_CODE_SUCCESS;
  }

  static int32_t UpdateStatus(QW_FPARAMS_DEF, int8_t status, bool dynamicTask) {
    return TSDB_CODE_SUCCESS;
  }

  static int32_t FetchBeforeNextIteration(QW_FPARAMS_DEF, int8_t phase,
                                          SQWPhaseInput* input, SQWPhaseOutput* output) {
    auto* self = active;
    self->stub.reset(qwHandlePrePhaseEvents);
    if (phase == QW_PHASE_PRE_CQUERY && ++self->preAdmissions == 2) {
      self->boundaryFetchCode = self->Fetch();
    }
    int32_t code = qwHandlePrePhaseEvents(QW_FPARAMS(), phase, input, output);
    self->stub.set(qwHandlePrePhaseEvents, FetchBeforeNextIteration);
    return code;
  }

  static int32_t ExecuteAnotherIteration(QW_FPARAMS_DEF, SQWTaskCtx* ctx,
                                         bool* queryStop, bool processOneBlock) {
    *queryStop = active->preAdmissions > 1;
    return TSDB_CODE_SUCCESS;
  }

  static QwSinkLifecycleTest* active;
  SQWorker worker = {};
  SQWTaskCtx* ctx = nullptr;
  Stub stub;
  std::atomic<int32_t> flagReads{0};
  std::atomic<int32_t> sinkReleases{0};
  std::atomic<bool> releasedWhileRunning{false};
  std::mutex mutex;
  std::condition_variable changed;
  bool completed = true;
  bool pauseFlags = false;
  bool readingFlags = false;
  bool resumeFlags = false;
  int32_t preAdmissions = 0;
  int32_t boundaryFetchCode = TSDB_CODE_SUCCESS;
};

QwSinkLifecycleTest* QwSinkLifecycleTest::active = nullptr;

TEST_F(QwSinkLifecycleTest, finalFetchWaitsForRunningContinuation) {
  pauseFlags = true;
  int32_t continueCode = TSDB_CODE_SUCCESS;
  std::thread continuation([&] { continueCode = Continue(); });
  bool entered = false;
  {
    std::unique_lock<std::mutex> lock(mutex);
    entered = changed.wait_for(lock, std::chrono::seconds(5), [&] { return readingFlags; });
  }
  if (entered) {
    EXPECT_TRUE(QW_QUERY_RUNNING(ctx));
    EXPECT_EQ(0, Fetch());
    EXPECT_TRUE(ctx->queryEnd);
    EXPECT_NE(nullptr, ctx->sinkHandle);
    EXPECT_EQ(0, sinkReleases.load());
  }
  {
    std::lock_guard<std::mutex> lock(mutex);
    resumeFlags = true;
  }
  changed.notify_all();
  continuation.join();
  ASSERT_TRUE(entered);
  EXPECT_EQ(0, continueCode);
  EXPECT_EQ(QW_PHASE_POST_CQUERY, QW_GET_PHASE(ctx));
  EXPECT_EQ(nullptr, ctx->sinkHandle);
  EXPECT_EQ(1, sinkReleases.load());
  EXPECT_FALSE(releasedWhileRunning.load());
}

TEST_F(QwSinkLifecycleTest, lateContinuationDoesNotAccessCompletedSink) {
  ASSERT_EQ(0, Fetch());
  ASSERT_EQ(nullptr, ctx->sinkHandle);
  ASSERT_EQ(1, sinkReleases.load());
  ASSERT_EQ(0, Continue());
  EXPECT_EQ(0, flagReads.load());
  EXPECT_EQ(QW_PHASE_POST_QUERY, QW_GET_PHASE(ctx));
  EXPECT_EQ(1, sinkReleases.load());
  EXPECT_FALSE(releasedWhileRunning.load());
}

TEST_F(QwSinkLifecycleTest, finalFetchBetweenIterationsFinishesContinuation) {
  stub.set(qwHandlePrePhaseEvents, FetchBeforeNextIteration);
  stub.set(qwExecTask, ExecuteAnotherIteration);
  ASSERT_EQ(0, Continue());
  EXPECT_EQ(2, preAdmissions);
  EXPECT_EQ(0, boundaryFetchCode);
  EXPECT_EQ(1, flagReads.load());
  EXPECT_EQ(QW_PHASE_POST_CQUERY, QW_GET_PHASE(ctx));
  EXPECT_EQ(nullptr, ctx->sinkHandle);
  EXPECT_EQ(1, sinkReleases.load());
  EXPECT_FALSE(releasedWhileRunning.load());
}

TEST_F(QwSinkLifecycleTest, finalFetchReleasesSinkAfterLeavingFetchPhase) {
  ASSERT_EQ(0, Fetch());
  EXPECT_TRUE(ctx->queryEnd);
  EXPECT_EQ(0, ctx->inFetch);
  EXPECT_EQ(nullptr, ctx->sinkHandle);
  EXPECT_EQ(1, sinkReleases.load());
  EXPECT_FALSE(releasedWhileRunning.load());
}

TEST_F(QwSinkLifecycleTest, finalFetchWaitsForInitialQuery) {
  ctx->phase = QW_PHASE_PRE_QUERY;
  ASSERT_EQ(0, Fetch());
  EXPECT_NE(nullptr, ctx->sinkHandle);
  EXPECT_EQ(0, sinkReleases.load());
  stub.set(qwUpdateTaskStatus, UpdateStatus);
  SQWPhaseInput input = {};
  ASSERT_EQ(0, qwHandlePostPhaseEvents(&worker, 5, 1, 2, 3, 0, 4,
                                      QW_PHASE_POST_QUERY, &input, nullptr));
  EXPECT_EQ(nullptr, ctx->sinkHandle);
  EXPECT_EQ(1, sinkReleases.load());
  EXPECT_FALSE(releasedWhileRunning.load());
}

TEST_F(QwSinkLifecycleTest, quickFetchReleasesSinkAfterLeavingQuickFetch) {
  QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_FETCH);
  int32_t savedPolicy = tsQueryRspPolicy;
  tsQueryRspPolicy = QUERY_RSP_POLICY_QUICK;
  SQWMsg msg = {};
  EXPECT_EQ(0, qwQuickRspFetchReq(&worker, 5, 1, 2, 3, 0, 4, &msg, 0));
  tsQueryRspPolicy = savedPolicy;
  EXPECT_EQ(nullptr, ctx->sinkHandle);
  EXPECT_EQ(1, sinkReleases.load());
  EXPECT_FALSE(releasedWhileRunning.load());
}

TEST_F(QwSinkLifecycleTest, continuationFinalFetchReleasesSinkAfterLeavingQuery) {
  QW_SET_EVENT_RECEIVED(ctx, QW_EVENT_FETCH);
  ASSERT_EQ(0, Continue());
  EXPECT_EQ(QW_PHASE_POST_CQUERY, QW_GET_PHASE(ctx));
  EXPECT_EQ(nullptr, ctx->sinkHandle);
  EXPECT_EQ(1, sinkReleases.load());
  EXPECT_FALSE(releasedWhileRunning.load());
}

TEST_F(QwSinkLifecycleTest, localFinalFetchReleasesSinkAfterLeavingFetch) {
  void* rsp = nullptr;
  ASSERT_EQ(0, qWorkerProcessLocalFetch(&worker, 5, 1, 2, 3, 0, 4, &rsp, nullptr));
  rpcFreeCont(rsp);
  EXPECT_EQ(0, ctx->inFetch);
  EXPECT_EQ(nullptr, ctx->sinkHandle);
  EXPECT_EQ(1, sinkReleases.load());
  EXPECT_FALSE(releasedWhileRunning.load());
}

TEST_F(QwSinkLifecycleTest, finalFetchKeepsDynamicSinkAlive) {
  ctx->dynamicTask = true;
  ASSERT_EQ(0, Fetch());
  EXPECT_NE(nullptr, ctx->sinkHandle);
  EXPECT_EQ(0, sinkReleases.load());
}

TEST_F(QwSinkLifecycleTest, finalFetchKeepsTwoPassSinkAlive) {
  ctx->noQuickFree = true;
  ASSERT_EQ(0, Fetch());
  EXPECT_NE(nullptr, ctx->sinkHandle);
  EXPECT_EQ(0, sinkReleases.load());
}

TEST_F(QwSinkLifecycleTest, unfinishedFetchKeepsSinkAlive) {
  completed = false;
  // Keep this fetch on the existing producer instead of queueing a new CQUERY.
  ctx->phase = QW_PHASE_PRE_CQUERY;
  ASSERT_EQ(0, Fetch());
  EXPECT_FALSE(ctx->queryEnd);
  EXPECT_NE(nullptr, ctx->sinkHandle);
  EXPECT_EQ(0, sinkReleases.load());
}

}  // namespace

TEST(qwTaskLifecycleTest, quickFetchRepliesWithOriginalExecutionError) {
  qwtCheckQuickFetchExecutionError(true);
}

TEST(qwTaskLifecycleTest, quickFetchErrorWithoutPendingRequestSendsNoReply) {
  qwtCheckQuickFetchExecutionError(false);
}

TEST(qwTaskLifecycleTest, delayFreeTaskKeepsCompletedHandleUntilContextCleanup) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  qTaskInfo_t taskHandle = (qTaskInfo_t)0x1;

  qwtTestDestroyTaskCount = 0;
  stubSetDestroyTask();

  ctx.delayFreeTask = true;
  ctx.taskHandle = taskHandle;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwHandleTaskComplete(&mgmt, 0, 0, 0, 0, 0, 0, &ctx));
  ASSERT_EQ(taskHandle, ctx.taskHandle);
  ASSERT_EQ(0, qwtTestDestroyTaskCount);

  qwFreeTaskCtx(&mgmt, 0, 0, 0, 0, 0, 0, &ctx);
  ASSERT_EQ(nullptr, ctx.taskHandle);
  ASSERT_EQ(1, qwtTestDestroyTaskCount);
}

TEST(qwTaskLifecycleTest, completedRegularTaskReleasesHandleImmediately) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  qTaskInfo_t taskHandle = (qTaskInfo_t)0x1;

  qwtTestDestroyTaskCount = 0;
  stubSetDestroyTask();

  ctx.taskHandle = taskHandle;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwHandleTaskComplete(&mgmt, 0, 0, 0, 0, 0, 0, &ctx));
  ASSERT_EQ(nullptr, ctx.taskHandle);
  ASSERT_EQ(1, qwtTestDestroyTaskCount);
}

TEST(qwTaskLifecycleTest, delayFreeTaskReleasesHandleAfterExecutionError) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  qTaskInfo_t taskHandle = (qTaskInfo_t)0x1;
  bool        queryStop = false;

  qwtTestDestroyTaskCount = 0;
  stubSetDestroyTask();
  stubSetExecTaskOptError();

  ctx.delayFreeTask = true;
  ctx.taskHandle = taskHandle;
  ASSERT_EQ(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR,
            qwExecTask(&mgmt, 0, 0, 0, 0, 0, 0, &ctx, &queryStop, false));
  ASSERT_EQ(nullptr, ctx.taskHandle);
  ASSERT_EQ(1, qwtTestDestroyTaskCount);
}

TEST(qwTaskLifecycleTest, delayFreeTaskReleasesHandleAfterSinkError) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  qTaskInfo_t taskHandle = (qTaskInfo_t)0x1;
  bool        queryStop = false;

  qwtTestDestroyTaskCount = 0;
  qwtTestPutDataBlockCount = 0;
  stubSetDestroyTask();
  stubSetExecTaskOptOneBlock();
  stubSetPutDataBlockError();

  ctx.delayFreeTask = true;
  ctx.taskHandle = taskHandle;
  ctx.sinkHandle = (DataSinkHandle)0x1;
  ASSERT_EQ(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR,
            qwExecTask(&mgmt, 0, 0, 0, 0, 0, 0, &ctx, &queryStop, false));
  ASSERT_EQ(nullptr, ctx.taskHandle);
  ASSERT_EQ(1, qwtTestDestroyTaskCount);
  ASSERT_EQ(1, qwtTestPutDataBlockCount);
}

TEST(qwTaskLifecycleTest, idleSweepRequiresAnArmedLiveQuery) {
  struct Cleanup {
    SQWorker worker = {};
    char root[PATH_MAX] = {};
    char saved[PATH_MAX] = {};
    Cleanup() {
      (void)taosGetEnv("TD_JOIN_TEST_IDLE_GATE_DIR", saved, sizeof(saved));
    }
    ~Cleanup() {
      (void)taosSetEnv("TD_JOIN_TEST_IDLE_GATE_DIR", saved);
      taosRemoveDir(root);
      taosHashCleanup(worker.ctxHash);
    }
  } cleanup;
  auto* mgmt = &cleanup.worker;
  mgmt->ctxHash =
      taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false,
                   HASH_NO_LOCK);
  ASSERT_NE(nullptr, mgmt->ctxHash);
  uint64_t qId = 101, cId = 2, tId = 3;
  int32_t eId = 0;
  char key[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {};
  QW_SET_QTID(key, qId, cId, tId, eId);
  SQWTaskCtx ctx = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            taosHashPut(mgmt->ctxHash, key, sizeof(key), &ctx, sizeof(ctx)));
  ASSERT_EQ(0, taosSetEnv("TD_JOIN_TEST_IDLE_GATE_DIR", ""));
  EXPECT_EQ(600, qwIdleTestCheckInterval(mgmt));
  if (tsTempDir[0] == 0) {
    ASSERT_EQ(0, osDefaultInit());
  }
  taosGetTmpfilePath(tsTempDir, "qw-idle-test", cleanup.root);
  ASSERT_EQ(0, taosMkDir(cleanup.root));
  ASSERT_EQ(0, taosSetEnv("TD_JOIN_TEST_IDLE_GATE_DIR", cleanup.root));
  EXPECT_EQ(600, qwIdleTestCheckInterval(mgmt));
  std::string directory = std::string(cleanup.root) + "/101";
  ASSERT_EQ(0, taosMkDir(directory.c_str()));
  std::string arm = directory + "/arm";
  for (const char* value : {"102\n", "101\n"}) {
    TdFilePtr file = taosOpenPrivateFile(arm.c_str(),
                                        TD_FILE_CREATE | TD_FILE_WRITE |
                                        TD_FILE_EXCL);
    ASSERT_NE(nullptr, file);
    EXPECT_EQ(4, taosWriteFile(file, value, 4));
    EXPECT_EQ(0, taosCloseFile(&file));
    terrno = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    EXPECT_EQ(value[2] == '1' ? 1 : 600, qwIdleTestCheckInterval(mgmt));
    EXPECT_EQ(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR, terrno);
    if (value[2] != '1') {
      EXPECT_EQ(0, taosRemoveFile(arm.c_str()));
    }
  }
  EXPECT_EQ(0, taosHashRemove(mgmt->ctxHash, key, sizeof(key)));
  EXPECT_EQ(600, qwIdleTestCheckInterval(mgmt));
}

TEST(qwTaskLifecycleTest, noFetchTimeoutClosesCorrelationSession) {
  SQWorker mgmt = {0};
  SCorrelationRuntimeOps ops = {0};
  SCorrelationTaskSession* session = reinterpret_cast<SCorrelationTaskSession*>(0x1);
  qwtCorrelationCloseCount = 0;
  qwtCorrelationCloseCode = TSDB_CODE_SUCCESS;
  ops.closeTaskSession = [](SCorrelationTaskSession*, int32_t code) {
    ++qwtCorrelationCloseCount;
    qwtCorrelationCloseCode = code;
  };
  mgmt.msgCb.pCorrelationOps = &ops;
  mgmt.ctxHash = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  ASSERT_NE(nullptr, mgmt.ctxHash);

  uint64_t qId = 1, cId = 2, tId = 3;
  int32_t eId = 4;
  char key[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(key, qId, cId, tId, eId);
  SQWTaskCtx ctx = {0};
  ctx.inFetch = 1;
  ctx.lastAckTs = 1;
  ctx.pCorrelationSession = session;
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(mgmt.ctxHash, key, sizeof(key), &ctx, sizeof(ctx)));

  qwChkDropTimeoutQuery(&mgmt, 1 + tsQueryNoFetchTimeoutSec - 1);
  EXPECT_EQ(0, qwtCorrelationCloseCount);
  qwChkDropTimeoutQuery(&mgmt, 1 + tsQueryNoFetchTimeoutSec);
  EXPECT_EQ(1, qwtCorrelationCloseCount);
  EXPECT_EQ(TSDB_CODE_QRY_NO_FETCH_TIMEOUT, qwtCorrelationCloseCode);
  auto* stored = static_cast<SQWTaskCtx*>(taosHashGet(mgmt.ctxHash, key, sizeof(key)));
  ASSERT_NE(nullptr, stored);
  EXPECT_EQ(TSDB_CODE_QRY_NO_FETCH_TIMEOUT, stored->rspCode);
  EXPECT_TRUE(QW_EVENT_RECEIVED(stored, QW_EVENT_DROP));
  taosHashCleanup(mgmt.ctxHash);
}

TEST(qwTaskLifecycleTest, activeCorrelationTaskTimeoutClosesSession) {
  SQWorker mgmt = {0};
  SCorrelationRuntimeOps ops = {0};
  qwtCorrelationCloseCount = 0;
  qwtCorrelationCloseCode = TSDB_CODE_SUCCESS;
  ops.closeTaskSession = [](SCorrelationTaskSession*, int32_t code) {
    ++qwtCorrelationCloseCount;
    qwtCorrelationCloseCode = code;
  };
  mgmt.msgCb.pCorrelationOps = &ops;

  SQWTaskCtx ctx = {0};
  ctx.inFetch = 1;
  ctx.pCorrelationSession = reinterpret_cast<SCorrelationTaskSession*>(0x1);
  EXPECT_FALSE(qwStopTask(&mgmt, 1, 2, 3, 4, 0, 5, &ctx, true, TSDB_CODE_SCH_TIMEOUT_ERROR));
  EXPECT_EQ(1, qwtCorrelationCloseCount);
  EXPECT_EQ(TSDB_CODE_SCH_TIMEOUT_ERROR, qwtCorrelationCloseCode);
  EXPECT_EQ(TSDB_CODE_SCH_TIMEOUT_ERROR, ctx.rspCode);
  EXPECT_TRUE(QW_EVENT_RECEIVED(&ctx, QW_EVENT_DROP));
}

TEST(qwTaskLifecycleTest, localBlockStreamStopsAtSinkBackpressure) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  qTaskInfo_t taskHandle = (qTaskInfo_t)0x1;
  bool        queryStop = false;

  qwtTestSinkBlockNum = 0;
  qwtTestSinkMaxBlockNum = 2;
  qwtTestStreamExecTaskOptCount = 0;
  Stub stub;
  stub.set(setTaskScalarExtraInfo, qwtSetTaskScalarExtraInfo);
  stub.set(qExecTaskOpt, qwtExecTaskOptStreamLocalBlocks);
  stub.set(dsPutDataBlock, qwtPutDataBlock);

  ctx.delayFreeTask = true;
  ctx.localBlockSink = true;
  ctx.taskHandle = taskHandle;
  ctx.sinkHandle = (DataSinkHandle)0x1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwExecTask(&mgmt, 0, 0, 0, 0, 0, 0, &ctx, &queryStop, false));
  ASSERT_TRUE(queryStop);
  ASSERT_EQ(1, qwtTestStreamExecTaskOptCount);
  ASSERT_EQ(2, qwtTestSinkBlockNum);
}

TEST(seqTest, normalCase) {
  void   *mgmt = NULL;
  int32_t code = 0;
  void   *mockPointer = (void *)0x1;
  SRpcMsg queryRpc = {0};
  SRpcMsg fetchRpc = {0};
  SRpcMsg dropRpc = {0};

  qwtInitLogFile();

  qwtBuildQueryReqMsg(&queryRpc);
  qwtBuildFetchReqMsg(&qwtfetchMsg, &fetchRpc);
  (void)qwtBuildDropReqMsg(&qwtdropMsg, &dropRpc); //ignore error

  stubSetStringToPlan();
  stubSetRpcSendResponse();
  stubSetExecTask();
  stubSetCreateExecTask();
  stubSetAsyncKillTask();
  stubSetDestroyTask();
  stubSetDestroyDataSinker();
  stubSetGetDataLength();
  stubSetEndPut();
  stubSetPutDataBlock();
  stubSetGetDataBlock();

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_EQ(code, 0);

  code = qWorkerProcessQueryMsg(mockPointer, mgmt, &queryRpc, 0);
  ASSERT_EQ(code, 0);

  // code = qWorkerProcessReadyMsg(mockPointer, mgmt, &readyRpc);
  // ASSERT_EQ(code, 0);

  code = qWorkerProcessFetchMsg(mockPointer, mgmt, &fetchRpc, 0);
  ASSERT_EQ(code, 0);

  code = qWorkerProcessDropMsg(mockPointer, mgmt, &dropRpc, 0);
  ASSERT_EQ(code, 0);

  qWorkerDestroy(&mgmt);
}

TEST(seqTest, cancelFirst) {
  void   *mgmt = NULL;
  int32_t code = 0;
  void   *mockPointer = (void *)0x1;
  SRpcMsg queryRpc = {0};
  SRpcMsg dropRpc = {0};

  qwtInitLogFile();

  qwtBuildQueryReqMsg(&queryRpc);
  (void)qwtBuildDropReqMsg(&qwtdropMsg, &dropRpc); //ignore error

  stubSetStringToPlan();
  stubSetRpcSendResponse();

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_EQ(code, 0);

  code = qWorkerProcessDropMsg(mockPointer, mgmt, &dropRpc, 0);
  ASSERT_EQ(code, 0);

  code = qWorkerProcessQueryMsg(mockPointer, mgmt, &queryRpc, 0);
  ASSERT_TRUE(0 != code);

  qWorkerDestroy(&mgmt);
}

TEST(seqTest, randCase) {
  void              *mgmt = NULL;
  int32_t            code = 0;
  void              *mockPointer = (void *)0x1;
  SRpcMsg            queryRpc = {0};
  SRpcMsg            readyRpc = {0};
  SRpcMsg            fetchRpc = {0};
  SRpcMsg            dropRpc = {0};
  SRpcMsg            statusRpc = {0};
  SResReadyReq       readyMsg = {0};
  SResFetchReq       fetchMsg = {0};
  STaskDropReq       dropMsg = {0};
  SSchTasksStatusReq statusMsg = {0};

  qwtInitLogFile();

  stubSetStringToPlan();
  stubSetRpcSendResponse();
  stubSetCreateExecTask();

  taosSeedRand(taosGetTimestampSec());

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_EQ(code, 0);

  int32_t t = 0;
  int32_t maxr = 10001;
  while (true) {
    int32_t r = taosRand() % maxr;

    if (r >= 0 && r < maxr / 5) {
      printf("Query,%d\n", t++);
      qwtBuildQueryReqMsg(&queryRpc);
      (void)qWorkerProcessQueryMsg(mockPointer, mgmt, &queryRpc, 0); //ignore error
    } else if (r >= maxr / 5 && r < maxr * 2 / 5) {
      // printf("Ready,%d\n", t++);
      // qwtBuildReadyReqMsg(&readyMsg, &readyRpc);
      // code = qWorkerProcessReadyMsg(mockPointer, mgmt, &readyRpc);
      // if (qwtTestEnableSleep) {
      //   taosUsleep(1);
      // }
    } else if (r >= maxr * 2 / 5 && r < maxr * 3 / 5) {
      printf("Fetch,%d\n", t++);
      qwtBuildFetchReqMsg(&fetchMsg, &fetchRpc);
      (void)qWorkerProcessFetchMsg(mockPointer, mgmt, &fetchRpc, 0); //ignore error
      if (qwtTestEnableSleep) {
        taosUsleep(1);
      }
    } else if (r >= maxr * 3 / 5 && r < maxr * 4 / 5) {
      printf("Drop,%d\n", t++);
      (void)qwtBuildDropReqMsg(&dropMsg, &dropRpc); //ignore error
      (void)qWorkerProcessDropMsg(mockPointer, mgmt, &dropRpc, 0); //ignore error
      if (qwtTestEnableSleep) {
        taosUsleep(1);
      }
    } else if (r >= maxr * 4 / 5 && r < maxr - 1) {
      printf("Status,%d\n", t++);
      if (qwtTestEnableSleep) {
        taosUsleep(1);
      }
    } else {
      printf("QUIT RAND NOW");
      break;
    }
  }

  qWorkerDestroy(&mgmt);
}

TEST(seqTest, multithreadRand) {
  void   *mgmt = NULL;
  int32_t code = 0;
  void   *mockPointer = (void *)0x1;

  qwtInitLogFile();

  stubSetStringToPlan();
  stubSetRpcSendResponse();
  stubSetExecTask();
  stubSetCreateExecTask();
  stubSetAsyncKillTask();
  stubSetDestroyTask();
  stubSetDestroyDataSinker();
  stubSetGetDataLength();
  stubSetEndPut();
  stubSetPutDataBlock();
  stubSetGetDataBlock();

  taosSeedRand(taosGetTimestampSec());

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_EQ(code, 0);

  TdThreadAttr thattr;
  (void)taosThreadAttrInit(&thattr); //ignore error

  TdThread t1, t2, t3, t4, t5, t6;
  (void)taosThreadCreate(&(t1), &thattr, queryThread, mgmt); //ignore error
  // (void)taosThreadCreate(&(t2), &thattr, readyThread, NULL); //ignore error
  (void)taosThreadCreate(&(t3), &thattr, fetchThread, NULL); //ignore error
  (void)taosThreadCreate(&(t4), &thattr, dropThread, NULL); //ignore error
  (void)taosThreadCreate(&(t6), &thattr, fetchQueueThread, mgmt); //ignore error

  while (true) {
    if (qwtTestDeadLoop) {
      taosSsleep(1);
    } else {
      taosSsleep(qwtTestMTRunSec);
      break;
    }
  }

  qwtTestStop = true;
  taosSsleep(3);

  qwtTestQueryQueueNum = 0;
  qwtTestQueryQueueRIdx = 0;
  qwtTestQueryQueueWIdx = 0;
  qwtTestQueryQueueLock = 0;
  qwtTestFetchQueueNum = 0;
  qwtTestFetchQueueRIdx = 0;
  qwtTestFetchQueueWIdx = 0;
  qwtTestFetchQueueLock = 0;

  qWorkerDestroy(&mgmt);
}

TEST(rcTest, shortExecshortDelay) {
  void   *mgmt = NULL;
  int32_t code = 0;
  void   *mockPointer = (void *)0x1;

  qwtInitLogFile();

  stubSetStringToPlan();
  stubSetRpcSendResponse();
  stubSetExecTask();
  stubSetCreateExecTask();
  stubSetAsyncKillTask();
  stubSetDestroyTask();
  stubSetDestroyDataSinker();
  stubSetGetDataLength();
  stubSetEndPut();
  stubSetPutDataBlock();
  stubSetGetDataBlock();

  taosSeedRand(taosGetTimestampSec());
  qwtTestStop = false;
  qwtTestQuitThreadNum = 0;

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_EQ(code, 0);

  qwtTestMaxExecTaskUsec = 0;
  qwtTestReqMaxDelayUsec = 0;

  (void)tsem_init(&qwtTestQuerySem, 0, 0); //ignore error
  (void)tsem_init(&qwtTestFetchSem, 0, 0); //ignore error

  TdThreadAttr thattr;
  (void)taosThreadAttrInit(&thattr); //ignore error

  TdThread t1, t2, t3, t4, t5;
  (void)taosThreadCreate(&(t1), &thattr, qwtclientThread, mgmt); //ignore error
  (void)taosThreadCreate(&(t2), &thattr, queryQueueThread, mgmt); //ignore error
  (void)taosThreadCreate(&(t3), &thattr, fetchQueueThread, mgmt); //ignore error

  while (true) {
    if (qwtTestDeadLoop) {
      taosSsleep(1);
    } else {
      taosSsleep(qwtTestMTRunSec);
      break;
    }
  }

  qwtTestStop = true;

  while (true) {
    if (qwtTestQuitThreadNum == 3) {
      break;
    }

    taosSsleep(1);

    if (qwtTestCaseFinished) {
      if (qwtTestQuitThreadNum < 3) {
        (void)tsem_post(&qwtTestQuerySem); //ignore error
        (void)tsem_post(&qwtTestFetchSem); //ignore error

        taosUsleep(10);
      }
    }
  }

  qwtTestQueryQueueNum = 0;
  qwtTestQueryQueueRIdx = 0;
  qwtTestQueryQueueWIdx = 0;
  qwtTestQueryQueueLock = 0;
  qwtTestFetchQueueNum = 0;
  qwtTestFetchQueueRIdx = 0;
  qwtTestFetchQueueWIdx = 0;
  qwtTestFetchQueueLock = 0;

  qWorkerDestroy(&mgmt);
}

TEST(rcTest, longExecshortDelay) {
  void   *mgmt = NULL;
  int32_t code = 0;
  void   *mockPointer = (void *)0x1;

  qwtInitLogFile();

  stubSetStringToPlan();
  stubSetRpcSendResponse();
  stubSetExecTask();
  stubSetCreateExecTask();
  stubSetAsyncKillTask();
  stubSetDestroyTask();
  stubSetDestroyDataSinker();
  stubSetGetDataLength();
  stubSetEndPut();
  stubSetPutDataBlock();
  stubSetGetDataBlock();

  taosSeedRand(taosGetTimestampSec());
  qwtTestStop = false;
  qwtTestQuitThreadNum = 0;

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_EQ(code, 0);

  qwtTestMaxExecTaskUsec = 1000000;
  qwtTestReqMaxDelayUsec = 0;

  (void)tsem_init(&qwtTestQuerySem, 0, 0); //ignore error
  (void)tsem_init(&qwtTestFetchSem, 0, 0); //ignore error

  TdThreadAttr thattr;
  (void)taosThreadAttrInit(&thattr); //ignore error

  TdThread t1, t2, t3, t4, t5;
  (void)taosThreadCreate(&(t1), &thattr, qwtclientThread, mgmt); //ignore error
  (void)taosThreadCreate(&(t2), &thattr, queryQueueThread, mgmt); //ignore error
  (void)taosThreadCreate(&(t3), &thattr, fetchQueueThread, mgmt); //ignore error

  while (true) {
    if (qwtTestDeadLoop) {
      taosSsleep(1);
    } else {
      taosSsleep(qwtTestMTRunSec);
      break;
    }
  }

  qwtTestStop = true;

  while (true) {
    if (qwtTestQuitThreadNum == 3) {
      break;
    }

    taosSsleep(1);

    if (qwtTestCaseFinished) {
      if (qwtTestQuitThreadNum < 3) {
        (void)tsem_post(&qwtTestQuerySem); //ignore error
        (void)tsem_post(&qwtTestFetchSem); //ignore error

        taosUsleep(10);
      }
    }
  }

  qwtTestQueryQueueNum = 0;
  qwtTestQueryQueueRIdx = 0;
  qwtTestQueryQueueWIdx = 0;
  qwtTestQueryQueueLock = 0;
  qwtTestFetchQueueNum = 0;
  qwtTestFetchQueueRIdx = 0;
  qwtTestFetchQueueWIdx = 0;
  qwtTestFetchQueueLock = 0;

  qWorkerDestroy(&mgmt);
}

TEST(rcTest, shortExeclongDelay) {
  void   *mgmt = NULL;
  int32_t code = 0;
  void   *mockPointer = (void *)0x1;

  qwtInitLogFile();

  stubSetStringToPlan();
  stubSetRpcSendResponse();
  stubSetExecTask();
  stubSetCreateExecTask();
  stubSetAsyncKillTask();
  stubSetDestroyTask();
  stubSetDestroyDataSinker();
  stubSetGetDataLength();
  stubSetEndPut();
  stubSetPutDataBlock();
  stubSetGetDataBlock();

  taosSeedRand(taosGetTimestampSec());
  qwtTestStop = false;
  qwtTestQuitThreadNum = 0;

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_EQ(code, 0);

  qwtTestMaxExecTaskUsec = 0;
  qwtTestReqMaxDelayUsec = 1000000;

  (void)tsem_init(&qwtTestQuerySem, 0, 0); //ignore error
  (void)tsem_init(&qwtTestFetchSem, 0, 0); //ignore error

  TdThreadAttr thattr;
  (void)taosThreadAttrInit(&thattr); //ignore error

  TdThread t1, t2, t3, t4, t5;
  (void)taosThreadCreate(&(t1), &thattr, qwtclientThread, mgmt); //ignore error
  (void)taosThreadCreate(&(t2), &thattr, queryQueueThread, mgmt); //ignore error
  (void)taosThreadCreate(&(t3), &thattr, fetchQueueThread, mgmt); //ignore error

  while (true) {
    if (qwtTestDeadLoop) {
      taosSsleep(1);
    } else {
      taosSsleep(qwtTestMTRunSec);
      break;
    }
  }

  qwtTestStop = true;

  while (true) {
    if (qwtTestQuitThreadNum == 3) {
      break;
    }

    taosSsleep(1);

    if (qwtTestCaseFinished) {
      if (qwtTestQuitThreadNum < 3) {
        (void)tsem_post(&qwtTestQuerySem); //ignore error
        (void)tsem_post(&qwtTestFetchSem); //ignore error

        taosUsleep(10);
      }
    }
  }

  qwtTestQueryQueueNum = 0;
  qwtTestQueryQueueRIdx = 0;
  qwtTestQueryQueueWIdx = 0;
  qwtTestQueryQueueLock = 0;
  qwtTestFetchQueueNum = 0;
  qwtTestFetchQueueRIdx = 0;
  qwtTestFetchQueueWIdx = 0;
  qwtTestFetchQueueLock = 0;

  qWorkerDestroy(&mgmt);
}

TEST(rcTest, dropTest) {
  void   *mgmt = NULL;
  int32_t code = 0;
  void   *mockPointer = (void *)0x1;

  qwtInitLogFile();

  stubSetStringToPlan();
  stubSetRpcSendResponse();
  stubSetExecTask();
  stubSetCreateExecTask();
  stubSetAsyncKillTask();
  stubSetDestroyTask();
  stubSetDestroyDataSinker();
  stubSetGetDataLength();
  stubSetEndPut();
  stubSetPutDataBlock();
  stubSetGetDataBlock();

  taosSeedRand(taosGetTimestampSec());

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_EQ(code, 0);

  (void)tsem_init(&qwtTestQuerySem, 0, 0); //ignore error
  (void)tsem_init(&qwtTestFetchSem, 0, 0); //ignore error

  TdThreadAttr thattr;
  (void)taosThreadAttrInit(&thattr); //ignore error

  TdThread t1, t2, t3, t4, t5;
  (void)taosThreadCreate(&(t1), &thattr, qwtclientThread, mgmt); //ignore error
  (void)taosThreadCreate(&(t2), &thattr, queryQueueThread, mgmt); //ignore error
  (void)taosThreadCreate(&(t3), &thattr, fetchQueueThread, mgmt); //ignore error

  while (true) {
    if (qwtTestDeadLoop) {
      taosSsleep(1);
    } else {
      taosSsleep(qwtTestMTRunSec);
      break;
    }
  }

  qwtTestStop = true;
  taosSsleep(3);

  qWorkerDestroy(&mgmt);
}

// Mock helpers for qWorkerInit error-path tests.
// These are placed outside the anonymous namespace so their addresses can be
// taken by Stub::set() directly (statically-linked targets).

static SHashObj *qwtMockHashInitNull(size_t capacity, _hash_fn_t fn, bool update, SHashLockTypeE type) {
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  return NULL;
}

static void *qwtMockTmrInitNull(int32_t maxTmr, int32_t resolution, int32_t longest, const char *label) {
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  return NULL;
}

// Regression test: before the fix, qWorkerInit crashed with SIGSEGV when
// taosHashInit returned NULL because taosMemoryFreeClear(mgmt) was called
// before the qError() that dereferenced mgmt.
TEST(initErrorTest, schHashAllocFail) {
  void   *mgmt = NULL;
  int32_t code = 0;

  qwtInitLogFile();

  Stub stub;
  stub.set(taosHashInit, qwtMockHashInitNull);

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)0x1;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;

  // Must not crash; must return a non-zero error code.
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_NE(code, TSDB_CODE_SUCCESS);
  // mgmt must remain NULL — init failed, nothing was handed out.
  ASSERT_EQ(mgmt, (void *)NULL);
}

// Regression test: when taosTmrInit fails the _return block must take the
// else-branch (correct cleanup) rather than calling qwRelease(0) which silently
// ignores the error and leaks schHash / ctxHash / mgmt.
TEST(initErrorTest, timerInitFail) {
  void   *mgmt = NULL;
  int32_t code = 0;

  qwtInitLogFile();

  Stub stub;
  stub.set(taosTmrInit, qwtMockTmrInitNull);

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)0x1;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;

  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_NE(code, TSDB_CODE_SUCCESS);
  ASSERT_EQ(mgmt, (void *)NULL);
}

int main(int argc, char **argv) {
  taosSeedRand(taosGetTimestampSec());
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

#pragma GCC diagnostic pop

namespace {
class SubqueryScopeTest : public testing::Test {
 protected:
  SQWorker worker = {};
  Stub stub;
  const uint64_t client = 42;
  int32_t savedPolicy = 0;

  void SetUp() override {
    savedPolicy = tsQueryRspPolicy;
    tsQueryRspPolicy = QUERY_RSP_POLICY_QUICK;
    worker.cfg.maxSchTaskNum = 4;
    worker.ctxHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
    worker.schHash = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BIGINT), false, HASH_NO_LOCK);
    ASSERT_NE(nullptr, worker.ctxHash);
    ASSERT_NE(nullptr, worker.schHash);
    ASSERT_EQ(0, qSubQCacheCreate(0, &worker.msgCb.pSubQCache));
    stub.set(qwRegisterQueryBrokenLinkArg, +[](QW_FPARAMS_DEF, SRpcHandleInfo*) -> int32_t { return 0; });
    stub.set(qwBuildAndSendQueryRsp, +[](int32_t, SRpcHandleInfo*, int32_t, SQWTaskCtx*) -> int32_t { return 0; });
  }

  void TearDown() override {
    tsQueryRspPolicy = savedPolicy;
    auto* sch = static_cast<SQWSchStatus*>(taosHashGet(worker.schHash, &client, sizeof(client)));
    if (sch) taosHashCleanup(sch->tasksHash);
    taosHashCleanup(worker.schHash);
    taosHashCleanup(worker.ctxHash);
    qSubQCacheDestroy(worker.msgCb.pSubQCache);
  }

  int32_t preprocess(uint64_t task, bool endpoints) {
    SQWMsg msg = {};
    msg.hasSubEndpoints = endpoints;
    msg.msgType = TDMT_SCH_QUERY;
    return qwPreprocessQuery(&worker, 1, 7, client, task, 0, 1, &msg);
  }

  int32_t drop(uint64_t task) { return qwDropTask(&worker, 1, 7, client, task, 0, 1); }

  SQWTaskCtx* acquire(uint64_t task) {
    SQWTaskCtx* ctx = nullptr;
    EXPECT_EQ(0, qwAcquireTaskCtx(&worker, 1, 7, client, task, 0, 1, &ctx));
    return ctx;
  }
};

TEST_F(SubqueryScopeTest, countsPreprocessedTasksAndRollsBackFailure) {
  auto* cache = worker.msgCb.pSubQCache;
  ASSERT_EQ(0, preprocess(1, false));
  EXPECT_EQ(0, qSubQCacheTestGetScopeSize(cache));
  ASSERT_EQ(0, drop(1));
  ASSERT_EQ(0, preprocess(2, true));
  ASSERT_EQ(0, preprocess(3, true));
  EXPECT_EQ(1, qSubQCacheTestGetScopeSize(cache));
  ASSERT_EQ(0, drop(2));
  EXPECT_EQ(1, qSubQCacheTestGetScopeSize(cache));
  ASSERT_EQ(0, drop(3));
  EXPECT_EQ(0, qSubQCacheTestGetScopeSize(cache));

  stub.reset(qwBuildAndSendQueryRsp);
  stub.set(qwBuildAndSendQueryRsp, +[](int32_t, SRpcHandleInfo*, int32_t, SQWTaskCtx* ctx) -> int32_t {
    EXPECT_NE(nullptr, ctx->pSubQScope);
    return TSDB_CODE_RPC_NETWORK_UNAVAIL;
  });
  EXPECT_EQ(TSDB_CODE_RPC_NETWORK_UNAVAIL, preprocess(4, true));
  EXPECT_EQ(0, taosHashGetSize(worker.ctxHash));
  EXPECT_EQ(0, qSubQCacheTestGetScopeSize(cache));
  EXPECT_EQ(0, qSubQCacheTestGetMapSize(cache));
  EXPECT_EQ(0, qSubQCacheTestGetActiveEntries(cache));
}

TEST_F(SubqueryScopeTest, completedTaskHandleDetachesScopeBeforeContextDrop) {
  auto* cache = worker.msgCb.pSubQCache;
  stub.set(qDestroyTask, +[](qTaskInfo_t) {});

  ASSERT_EQ(0, preprocess(10, true));
  ASSERT_EQ(0, preprocess(11, true));
  EXPECT_EQ(1, qSubQCacheTestGetScopeSize(cache));

  SQWTaskCtx* c10 = acquire(10);
  ASSERT_NE(nullptr, c10);
  c10->needFetch = true;
  c10->taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x10));
  ASSERT_EQ(0, qwHandleTaskComplete(&worker, 1, 7, client, 10, 0, 1, c10));
  EXPECT_EQ(nullptr, c10->taskHandle);
  EXPECT_EQ(nullptr, c10->pSubQScope);
  qwReleaseTaskCtx(&worker, c10);
  EXPECT_EQ(1, qSubQCacheTestGetScopeSize(cache));

  SQWTaskCtx* c11 = acquire(11);
  ASSERT_NE(nullptr, c11);
  c11->needFetch = true;
  c11->taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x11));
  ASSERT_EQ(0, qwHandleTaskComplete(&worker, 1, 7, client, 11, 0, 1, c11));
  EXPECT_EQ(nullptr, c11->taskHandle);
  EXPECT_EQ(nullptr, c11->pSubQScope);
  qwReleaseTaskCtx(&worker, c11);
  EXPECT_EQ(0, qSubQCacheTestGetScopeSize(cache));
  EXPECT_EQ(0, qSubQCacheTestGetMapSize(cache));
  EXPECT_EQ(0, qSubQCacheTestGetActiveEntries(cache));

  ASSERT_EQ(0, drop(10));
  ASSERT_EQ(0, drop(11));
  EXPECT_EQ(0, qSubQCacheTestGetScopeSize(cache));

  ASSERT_EQ(0, preprocess(12, true));
  SQWTaskCtx* c12 = acquire(12);
  ASSERT_NE(nullptr, c12);
  c12->needFetch = true;
  c12->delayFreeTask = true;
  c12->taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x12));
  ASSERT_EQ(0, qwHandleTaskComplete(&worker, 1, 7, client, 12, 0, 1, c12));
  EXPECT_NE(nullptr, c12->taskHandle);
  EXPECT_NE(nullptr, c12->pSubQScope);
  qwReleaseTaskCtx(&worker, c12);
  EXPECT_EQ(1, qSubQCacheTestGetScopeSize(cache));

  ASSERT_EQ(0, drop(12));
  EXPECT_EQ(0, qSubQCacheTestGetScopeSize(cache));
  EXPECT_EQ(0, qSubQCacheTestGetActiveEntries(cache));
}
}  // namespace

class SubqueryPreprocessTest : public testing::Test {
 protected:
  SQWSubQPreproc* ctx = nullptr;
  SSDataBlock* in = nullptr;
  SSDataBlock* out = nullptr;
  SColumnInfoData* col = nullptr;

  void TearDown() override {
    blockDataDestroy(in);
    blockDataDestroy(out);
    qwSubQPreprocDestroy(&ctx);
  }

  void init(ESubQueryType mode, int8_t type, int rows) {
    qwSubQPreprocDestroy(&ctx);
    ASSERT_EQ(0, qwSubQPreprocCreate(mode, &ctx));
    blockDataDestroy(in);
    in = nullptr;
    ASSERT_EQ(0, createDataBlock(&in));
    int bytes = IS_VAR_DATA_TYPE(type) ? 512 : tDataTypes[type].bytes;
    auto schema = createColumnInfoData(type, bytes, 1);
    ASSERT_EQ(0, blockDataAppendColInfo(in, &schema));
    ASSERT_EQ(0, blockDataEnsureCapacity(in, rows));
    col = static_cast<SColumnInfoData*>(taosArrayGet(in->pDataBlock, 0));
    in->info.rows = rows;
  }

  void process(EQWSubQPreprocAction expected) {
    blockDataDestroy(out);
    out = nullptr;
    EQWSubQPreprocAction action = QW_SUBQ_PREPROC_PASS;
    bool owned = false;
    ASSERT_EQ(0, qwSubQPreprocProcess(ctx, in, &action, &out, &owned));
    EXPECT_EQ(expected, action);
    EXPECT_EQ(out != nullptr, owned);
  }

  void flush(int rows) {
    blockDataDestroy(out);
    out = nullptr;
    ASSERT_EQ(0, qwSubQPreprocFlush(ctx, &out));
    ASSERT_EQ(rows, out ? out->info.rows : 0);
  }
};

TEST_F(SubqueryPreprocessTest, fullIntegerDomainRequiresLateBoundaryValue) {
  for (int type : {TSDB_DATA_TYPE_TINYINT, TSDB_DATA_TYPE_UTINYINT}) {
    SCOPED_TRACE(type);
    init(E_SUB_QUERY_COLUMN_DEDUP_SAT, type, 255);
    for (int i = 0; i < 255; ++i) {
      char byte = static_cast<char>(type == TSDB_DATA_TYPE_TINYINT ? i - 127 : i);
      ASSERT_EQ(0, colDataSetVal(col, i, &byte, false));
    }
    process(QW_SUBQ_PREPROC_SKIP);
    process(QW_SUBQ_PREPROC_SKIP);
    in->info.rows = 1;
    char last = static_cast<char>(type == TSDB_DATA_TYPE_TINYINT ? -128 : 255);
    ASSERT_EQ(0, colDataSetVal(col, 0, &last, false));
    process(QW_SUBQ_PREPROC_EARLY_STOP);
    ASSERT_NE(nullptr, out);
    EXPECT_EQ(256, out->info.rows);
    auto* result = static_cast<SColumnInfoData*>(taosArrayGet(out->pDataBlock, 0));
    EXPECT_FALSE(colDataIsNull_s(result, 255));
    EXPECT_EQ(last, *colDataGetData(result, 255));
    flush(0);
  }
}

TEST_F(SubqueryPreprocessTest, booleanSaturationKeepsPriorNull) {
  init(E_SUB_QUERY_COLUMN_DEDUP_SAT, TSDB_DATA_TYPE_BOOL, 4);
  char zero = 0, one = 1;
  colDataSetNULL(col, 0);
  ASSERT_EQ(0, colDataSetVal(col, 1, &zero, false));
  ASSERT_EQ(0, colDataSetVal(col, 2, &one, false));
  colDataSetNULL(col, 3);
  process(QW_SUBQ_PREPROC_EARLY_STOP);
  ASSERT_NE(nullptr, out);
  EXPECT_EQ(3, out->info.rows);
  auto* result = static_cast<SColumnInfoData*>(taosArrayGet(out->pDataBlock, 0));
  EXPECT_TRUE(colDataIsNull_s(result, 0));
}

TEST_F(SubqueryPreprocessTest, noncanonicalBooleanRetainsInput) {
  init(E_SUB_QUERY_COLUMN_DEDUP_SAT, TSDB_DATA_TYPE_BOOL, 1);
  char invalid = 3;
  ASSERT_EQ(0, colDataSetVal(col, 0, &invalid, false));
  process(QW_SUBQ_PREPROC_PASS);
  flush(0);
}

TEST_F(SubqueryPreprocessTest, nullWitnessAfterHashPassthrough) {
  init(E_SUB_QUERY_COLUMN_NOT_IN_TRUE_ONLY, TSDB_DATA_TYPE_INT, 2049);
  for (int i = 0; i <= 2048; ++i) ASSERT_EQ(0, colDataSetVal(col, i, reinterpret_cast<char*>(&i), false));
  process(QW_SUBQ_PREPROC_PASS);
  colDataSetNULL(col, 1024);
  process(QW_SUBQ_PREPROC_EARLY_STOP);
  ASSERT_NE(nullptr, out);
  EXPECT_EQ(1, out->info.rows);
  EXPECT_TRUE(colDataIsNull_s(static_cast<SColumnInfoData*>(taosArrayGet(out->pDataBlock, 0)), 0));
  flush(0);
}

TEST_F(SubqueryPreprocessTest, allNullStringInPositiveWhere) {
  for (auto mode : {E_SUB_QUERY_COLUMN_IN_TRUE_ONLY, E_SUB_QUERY_COLUMN_NEG_ANY_TRUE_ONLY,
                    E_SUB_QUERY_COLUMN_NOT_IN_TRUE_ONLY, E_SUB_QUERY_COLUMN_NEG_ALL_TRUE_ONLY}) {
    init(mode, TSDB_DATA_TYPE_VARCHAR, 4);
    for (int i = 0; i < 4; ++i) colDataSetNULL(col, i);
    bool stop = mode == E_SUB_QUERY_COLUMN_NOT_IN_TRUE_ONLY || mode == E_SUB_QUERY_COLUMN_NEG_ALL_TRUE_ONLY;
    process(stop ? QW_SUBQ_PREPROC_EARLY_STOP : QW_SUBQ_PREPROC_SKIP);
    if (stop) {
      ASSERT_NE(nullptr, out);
      ASSERT_EQ(1, out->info.rows);
      EXPECT_TRUE(colDataIsNull_s(static_cast<SColumnInfoData*>(taosArrayGet(out->pDataBlock, 0)), 0));
    }
    flush(0);
  }
}

namespace {
struct LocalSubquerySink {
  std::vector<int64_t> rows;
  std::vector<bool> borrowed;
  bool fail = false;
  int pauseAt = 0;
};

int32_t putLocalSubqueryBlock(DataSinkHandle handle, const SInputData* input, bool* more) {
  auto* sink = reinterpret_cast<LocalSubquerySink*>(handle);
  if (sink->fail) return TSDB_CODE_OUT_OF_MEMORY;
  auto* block = (SSDataBlock*)input->pData;
  sink->rows.push_back(block->info.rows);
  sink->borrowed.push_back(input->blockIsBorrowed);
  *more = static_cast<int>(sink->rows.size()) != sink->pauseAt;
  if (input->blockIsBorrowed) blockDataRecycle(block);
  else blockDataDestroy(block);
  taosMemoryFree(input->pTask);
  return 0;
}
}  // namespace

TEST_F(SubqueryPreprocessTest, localDirectAndResultListNullWitness) {
  for (bool direct : {true, false}) {
    for (bool fail : {true, false}) {
      init(E_SUB_QUERY_COLUMN_NOT_IN_TRUE_ONLY, TSDB_DATA_TYPE_INT, 1);
      colDataSetNULL(col, 0);
      LocalSubquerySink sink;
      sink.fail = fail;
      SQWTaskCtx task = {};
      task.sinkHandle = (DataSinkHandle)&sink;
      task.pSubQPreproc = ctx;
      Stub stub;
      stub.set(dsPutDataBlock, putLocalSubqueryBlock);
      bool more = true;
      EXPECT_EQ(fail ? TSDB_CODE_OUT_OF_MEMORY : 0, qwProcessLocalBlock(&task, in, direct, &more));
      if (direct) in = nullptr;
      EXPECT_FALSE(more);
      EXPECT_EQ(!fail, task.subQEarlyStop);
      if (!fail) {
        EXPECT_EQ(std::vector<int64_t>{1}, sink.rows);
        EXPECT_EQ(std::vector<bool>{false}, sink.borrowed);
      }
    }
  }
}

TEST_F(SubqueryPreprocessTest, localFallbackDeliversBothBlocksAtBackpressure) {
  init(E_SUB_QUERY_COLUMN_DEDUP, TSDB_DATA_TYPE_INT, 2049);
  SQWTaskCtx task = {};
  LocalSubquerySink sink;
  sink.pauseAt = 1;
  task.sinkHandle = (DataSinkHandle)&sink;
  task.pSubQPreproc = ctx;
  Stub stub;
  stub.set(dsPutDataBlock, putLocalSubqueryBlock);
  int32_t key = -1;
  ASSERT_EQ(0, colDataSetVal(col, 0, (const char*)&key, false));
  in->info.rows = 1;
  bool more = false;
  ASSERT_EQ(0, qwProcessLocalBlock(&task, in, false, &more));
  EXPECT_TRUE(more);
  EXPECT_TRUE(sink.rows.empty());
  in->info.rows = 2049;
  for (int32_t i = 0; i < 2049; ++i) colDataSetInt32(col, i, &i);
  ASSERT_EQ(0, qwProcessLocalBlock(&task, in, true, &more));
  in = nullptr;
  EXPECT_EQ((std::vector<int64_t>{1, 2049}), sink.rows);
  EXPECT_EQ((std::vector<bool>{false, true}), sink.borrowed);
  EXPECT_FALSE(more);
  EXPECT_FALSE(task.subQEarlyStop);
  flush(0);
}

TEST_F(SubqueryPreprocessTest, localMaterializedBlockAndLeaseAllocationFailure) {
  init(E_SUB_QUERY_COLUMN_DEDUP, TSDB_DATA_TYPE_INT, 2048);
  for (int32_t i = 0; i < 2048; ++i) colDataSetInt32(col, i, &i);
  SQWTaskCtx task = {};
  LocalSubquerySink sink;
  task.sinkHandle = (DataSinkHandle)&sink;
  task.pSubQPreproc = ctx;
  bool more = false;
  {
    Stub stub;
    stub.set(dsPutDataBlock, putLocalSubqueryBlock);
    ASSERT_EQ(0, qwProcessLocalBlock(&task, in, false, &more));
    EXPECT_TRUE(more);
    EXPECT_EQ(std::vector<int64_t>{2048}, sink.rows);
    EXPECT_EQ(std::vector<bool>{false}, sink.borrowed);
  }
  // Direct PASS returns its loan once when the dispatcher cannot allocate a lease.
  task.pSubQPreproc = nullptr;
  static int recycled;
  recycled = 0;
  {
    Stub stub;
    stub.set(taosMemCalloc, +[](int64_t, int64_t) -> void* {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return nullptr;
    });
    stub.set(blockDataRecycle, +[](SSDataBlock*) { ++recycled; });
    EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, qwProcessLocalBlock(&task, in, true, &more));
    EXPECT_FALSE(more);
  }
  EXPECT_EQ(1, recycled);
}

TEST_F(SubqueryPreprocessTest, localDetachedResultRestoresSlotOnSinkError) {
  init(E_SUB_QUERY_COLUMN_DEDUP, TSDB_DATA_TYPE_INT, 1);
  SQWTaskCtx task = {};
  LocalSubquerySink sink;
  sink.fail = true;
  task.sinkHandle = (DataSinkHandle)&sink;
  static SSDataBlock* restored;
  restored = nullptr;
  Stub stub;
  stub.set(dsPutDataBlock, putLocalSubqueryBlock);
  stub.set(qDetachExecTaskResultBlock, +[](qTaskInfo_t, SSDataBlock*, int32_t* slot) -> int32_t {
    *slot = 7;
    return 0;
  });
  stub.set(qRestoreExecTaskResultBlock, +[](qTaskInfo_t, int32_t slot, SSDataBlock* block) -> int32_t {
    EXPECT_EQ(7, slot);
    restored = block;
    return 0;
  });
  bool more = true;
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, qwProcessLocalBlock(&task, in, false, &more));
  EXPECT_FALSE(more);
  EXPECT_EQ(in, restored);
}

TEST_F(SubqueryPreprocessTest, finiteDomainAvoidsHeapKeyTable) {
  init(E_SUB_QUERY_COLUMN_DEDUP_SAT, TSDB_DATA_TYPE_TINYINT, 256);
  for (int i = 0; i < 256; ++i) {
    char byte = static_cast<char>(i);
    ASSERT_EQ(0, colDataSetVal(col, i, &byte, false));
  }
  Stub stub;
  stub.set(taosMemCalloc, +[](int64_t count, int64_t size) -> void* {
    if (count >= 4096) {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return nullptr;
    }
    void* memory = taosMemMalloc(count * size);
    if (memory) memset(memory, 0, count * size);
    return memory;
  });
  process(QW_SUBQ_PREPROC_EARLY_STOP);
  ASSERT_NE(nullptr, out);
  EXPECT_EQ(256, out->info.rows);
}

TEST_F(SubqueryPreprocessTest, typedKeysAcrossBlocks) {
  for (int type : {TSDB_DATA_TYPE_BOOL, TSDB_DATA_TYPE_TINYINT, TSDB_DATA_TYPE_SMALLINT, TSDB_DATA_TYPE_INT,
                   TSDB_DATA_TYPE_BIGINT, TSDB_DATA_TYPE_UTINYINT, TSDB_DATA_TYPE_USMALLINT, TSDB_DATA_TYPE_UINT,
                   TSDB_DATA_TYPE_UBIGINT, TSDB_DATA_TYPE_TIMESTAMP, TSDB_DATA_TYPE_FLOAT, TSDB_DATA_TYPE_DOUBLE,
                   TSDB_DATA_TYPE_DECIMAL64, TSDB_DATA_TYPE_DECIMAL, TSDB_DATA_TYPE_VARCHAR, TSDB_DATA_TYPE_NCHAR,
                   TSDB_DATA_TYPE_VARBINARY}) {
    SCOPED_TRACE(type);
    init(E_SUB_QUERY_COLUMN_DEDUP, type, 4);
    char first[16] = {}, second[16] = {}, repeat[16] = {};
    if (IS_VAR_DATA_TYPE(type)) {
      varDataSetLen(first, 4);
      varDataSetLen(second, 4);
      varDataVal(second)[3] = 1;
    } else if (type == TSDB_DATA_TYPE_FLOAT) {
      float one = 1.0f;
      memcpy(second, &one, sizeof(one));
    } else if (type == TSDB_DATA_TYPE_DOUBLE) {
      double one = 1.0;
      memcpy(second, &one, sizeof(one));
    } else {
      second[col->info.bytes - 1] = 1;
    }
    memcpy(repeat, first, sizeof(first));
    if (type == TSDB_DATA_TYPE_FLOAT) {
      float negZero = -0.0f;
      memcpy(repeat, &negZero, sizeof(negZero));
    } else if (type == TSDB_DATA_TYPE_DOUBLE) {
      double negZero = -0.0;
      memcpy(repeat, &negZero, sizeof(negZero));
    }
    ASSERT_EQ(0, colDataSetVal(col, 0, first, false));
    ASSERT_EQ(0, colDataSetVal(col, 1, second, false));
    ASSERT_EQ(0, colDataSetVal(col, 2, repeat, false));
    colDataSetNULL(col, 3);
    process(QW_SUBQ_PREPROC_SKIP);
    process(QW_SUBQ_PREPROC_SKIP);
    EXPECT_EQ(4, in->info.rows);
    flush(3);
    ASSERT_NE(nullptr, out);
    auto* result = static_cast<SColumnInfoData*>(taosArrayGet(out->pDataBlock, 0));
    EXPECT_EQ(0, memcmp(colDataGetData(result, 1), second, IS_VAR_DATA_TYPE(type) ? varDataTLen(second) : col->info.bytes));
    EXPECT_TRUE(colDataIsNull_s(result, 2));
    flush(0);
  }
}

TEST_F(SubqueryPreprocessTest, batchAndLosslessFallback) {
  init(E_SUB_QUERY_COLUMN_DEDUP, TSDB_DATA_TYPE_INT, 2048);
  for (int i = 0; i < 2048; ++i) colDataSetInt32(col, i, &i);
  process(QW_SUBQ_PREPROC_EMIT_BLOCK);
  ASSERT_NE(nullptr, out);
  EXPECT_EQ(2048, out->info.rows);
  process(QW_SUBQ_PREPROC_SKIP);
  int last = 2048;
  colDataSetInt32(col, 2047, &last);
  process(QW_SUBQ_PREPROC_PASS);
  process(QW_SUBQ_PREPROC_PASS);
  flush(0);

  init(E_SUB_QUERY_COLUMN_DEDUP, TSDB_DATA_TYPE_INT, 2049);
  in->info.rows = 1;
  int previous = -1;
  colDataSetInt32(col, 0, &previous);
  process(QW_SUBQ_PREPROC_SKIP);
  in->info.rows = 2049;
  for (int i = 0; i < 2049; ++i) colDataSetInt32(col, i, &i);
  process(QW_SUBQ_PREPROC_EMIT_AND_PASS);
  ASSERT_NE(nullptr, out);
  ASSERT_EQ(1, out->info.rows);
  auto* pending = static_cast<SColumnInfoData*>(taosArrayGet(out->pDataBlock, 0));
  EXPECT_EQ(-1, GET_INT32_VAL(colDataGetData(pending, 0)));
  for (int i = 0; i < 2049; ++i) ASSERT_EQ(i, GET_INT32_VAL(colDataGetData(col, i)));
  process(QW_SUBQ_PREPROC_PASS);
  flush(0);
}

TEST_F(SubqueryPreprocessTest, firstBlockExceedingKeyLimitBorrowsInputWithoutAllocation) {
  init(E_SUB_QUERY_COLUMN_DEDUP, TSDB_DATA_TYPE_INT, 2049);
  for (int32_t i = 0; i < 2049; ++i) colDataSetInt32(col, i, &i);
  {
    Stub stub;
    stub.set(taosMemCalloc, +[](int64_t, int64_t) -> void* {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return nullptr;
    });
    process(QW_SUBQ_PREPROC_PASS);
    EXPECT_EQ(nullptr, out);
    flush(0);
    EXPECT_EQ(nullptr, out);
  }
  for (int32_t i = 0; i < 2049; ++i) ASSERT_EQ(i, GET_INT32_VAL(colDataGetData(col, i)));
  in->info.rows = 1;
  process(QW_SUBQ_PREPROC_PASS);
}

TEST_F(SubqueryPreprocessTest, emptyAndNegativeQuantifiers) {
  for (bool hasNull : {false, true}) {
    for (int distinct : {0, 1, 2}) {
      init(E_SUB_QUERY_COLUMN_NEG, TSDB_DATA_TYPE_INT, 1);
      in->info.rows = 0;
      process(QW_SUBQ_PREPROC_SKIP);
      in->info.rows = 1;
      if (hasNull) {
        colDataSetNULL(col, 0);
        process(QW_SUBQ_PREPROC_SKIP);
      }
      for (int v = 1; v <= distinct; ++v) {
        ASSERT_EQ(0, colDataSetVal(col, 0, reinterpret_cast<const char*>(&v), false));
        process(v == 2 ? QW_SUBQ_PREPROC_EARLY_STOP : QW_SUBQ_PREPROC_SKIP);
        if (v == 1) process(QW_SUBQ_PREPROC_SKIP);
      }
      if (distinct == 2) {
        ASSERT_NE(nullptr, out);
        ASSERT_EQ(2, out->info.rows);
        auto* values = static_cast<SColumnInfoData*>(taosArrayGet(out->pDataBlock, 0));
        EXPECT_EQ(1, GET_INT32_VAL(colDataGetData(values, 0)));
        EXPECT_EQ(2, GET_INT32_VAL(colDataGetData(values, 1)));
        flush(0);
      } else {
        flush(hasNull + distinct);
      }
    }
  }
  init(E_SUB_QUERY_ROWNUM, TSDB_DATA_TYPE_INT, 3);
  colDataSetNULL(col, 0);
  process(QW_SUBQ_PREPROC_EARLY_STOP);
  ASSERT_NE(nullptr, out);
  EXPECT_EQ(1, out->info.rows);
  EXPECT_EQ(3, in->info.rows);
  flush(0);
}

TEST_F(SubqueryPreprocessTest, allocationFailureReleasesPartialOutput) {
  init(E_SUB_QUERY_ROWNUM, TSDB_DATA_TYPE_INT, 1);
  Stub stub;
  stub.set(blockDataEnsureCapacity, +[](SSDataBlock*, uint32_t) -> int32_t { return TSDB_CODE_OUT_OF_MEMORY; });
  EQWSubQPreprocAction action;
  bool owned = true;
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, qwSubQPreprocProcess(ctx, in, &action, &out, &owned));
  EXPECT_EQ(nullptr, out);
  EXPECT_FALSE(owned);
}

TEST_F(SubqueryPreprocessTest, longAndNearlyEqualKeysPassThrough) {
  init(E_SUB_QUERY_COLUMN_DEDUP, TSDB_DATA_TYPE_VARCHAR, 1);
  char key[320] = {};
  varDataSetLen(key, 3);
  ASSERT_EQ(0, colDataSetVal(col, 0, key, false));
  process(QW_SUBQ_PREPROC_SKIP);
  varDataSetLen(key, 300);
  ASSERT_EQ(0, colDataSetVal(col, 0, key, false));
  process(QW_SUBQ_PREPROC_EMIT_AND_PASS);
  ASSERT_NE(nullptr, out);
  EXPECT_EQ(1, out->info.rows);
  process(QW_SUBQ_PREPROC_PASS);

  init(E_SUB_QUERY_COLUMN_NEG, TSDB_DATA_TYPE_FLOAT, 1);
  float first = 0;
  ASSERT_EQ(0, colDataSetVal(col, 0, reinterpret_cast<char*>(&first), false));
  process(QW_SUBQ_PREPROC_SKIP);
  float second = FLT_EPSILON / 2;
  ASSERT_EQ(0, colDataSetVal(col, 0, reinterpret_cast<char*>(&second), false));
  process(QW_SUBQ_PREPROC_EMIT_AND_PASS);
}

TEST_F(SubqueryPreprocessTest, nullStringNeedsNoPayload) {
  init(E_SUB_QUERY_COLUMN_NEG, TSDB_DATA_TYPE_NCHAR, 2);
  colDataSetNULL(col, 0);
  colDataSetNULL(col, 1);
  process(QW_SUBQ_PREPROC_SKIP);
  flush(1);
  ASSERT_NE(nullptr, out);
  EXPECT_TRUE(colDataIsNull_s(static_cast<SColumnInfoData*>(taosArrayGet(out->pDataBlock, 0)), 0));
}

TEST_F(SubqueryPreprocessTest, membershipContinuesAfterNullStringBlock) {
  init(E_SUB_QUERY_COLUMN_DEDUP, TSDB_DATA_TYPE_VARCHAR, 2);
  auto schema = createColumnInfoData(TSDB_DATA_TYPE_INT, sizeof(int32_t), 2);
  ASSERT_EQ(0, blockDataAppendColInfo(in, &schema));
  auto* slot = static_cast<SColumnInfoData*>(taosArrayGet(in->pDataBlock, 1));
  ASSERT_EQ(0, colInfoDataEnsureCapacity(slot, 2, true));
  col = static_cast<SColumnInfoData*>(taosArrayGet(in->pDataBlock, 0));
  ASSERT_EQ(nullptr, col->pData);
  colDataSetNItemsNull(col, 0, 2);
  int32_t tag = 10;
  colDataSetInt32(slot, 0, &tag);
  colDataSetInt32(slot, 1, &tag);
  process(QW_SUBQ_PREPROC_SKIP);

  char key[VARSTR_HEADER_SIZE + 1] = {};
  varDataSetLen(key, 1);
  varDataVal(key)[0] = 'x';
  ASSERT_EQ(0, colDataCopyNItems(col, 0, key, 2, false));
  tag = 20;
  colDataSetInt32(slot, 0, &tag);
  tag = 30;
  colDataSetInt32(slot, 1, &tag);
  process(QW_SUBQ_PREPROC_SKIP);
  process(QW_SUBQ_PREPROC_SKIP);

  flush(2);
  ASSERT_NE(nullptr, out);
  auto* values = static_cast<SColumnInfoData*>(taosArrayGet(out->pDataBlock, 0));
  auto* tags = static_cast<SColumnInfoData*>(taosArrayGet(out->pDataBlock, 1));
  EXPECT_TRUE(colDataIsNull_s(values, 0));
  ASSERT_FALSE(colDataIsNull_s(values, 1));
  EXPECT_EQ(0, memcmp(key, colDataGetData(values, 1), sizeof(key)));
  EXPECT_EQ(10, GET_INT32_VAL(colDataGetData(tags, 0)));
  EXPECT_EQ(20, GET_INT32_VAL(colDataGetData(tags, 1)));
}

TEST_F(SubqueryPreprocessTest, legacyMembershipPassesThrough) {
  ASSERT_EQ(0, qwSubQPreprocCreate(E_SUB_QUERY_COLUMN, &ctx));
  EXPECT_EQ(nullptr, ctx);
}

TEST_F(SubqueryPreprocessTest, trimmedBroadcastNullNeedsNoPayload) {
  for (auto mode : {E_SUB_QUERY_ROWNUM, E_SUB_QUERY_COLUMN_DEDUP, E_SUB_QUERY_COLUMN_NEG}) {
    SCOPED_TRACE(mode);
    init(mode, TSDB_DATA_TYPE_VARCHAR, 3);
    char key[VARSTR_HEADER_SIZE + 1] = {};
    varDataSetLen(key, 1);
    varDataVal(key)[0] = 'x';
    ASSERT_EQ(0, colDataCopyNItems(col, 0, key, 3, false));
    colDataSetNItemsNull(col, 0, 2);
    blockDataKeepFirstNRows(in, 1);

    // qExecTaskOpt returns a copy of the operator output to the ordinary dispatcher.
    SSDataBlock* result = nullptr;
    ASSERT_EQ(0, createOneDataBlock(in, true, &result));
    blockDataDestroy(in);
    in = result;
    col = static_cast<SColumnInfoData*>(taosArrayGet(in->pDataBlock, 0));
    ASSERT_TRUE(col->reassigned);
    ASSERT_EQ(nullptr, col->pData);
    ASSERT_EQ(-1, col->varmeta.offset[0]);

    if (mode == E_SUB_QUERY_ROWNUM) {
      process(QW_SUBQ_PREPROC_EARLY_STOP);
    } else {
      process(QW_SUBQ_PREPROC_SKIP);
      flush(1);
    }
    ASSERT_NE(nullptr, out);
    ASSERT_EQ(1, out->info.rows);
    EXPECT_TRUE(colDataIsNull_s(static_cast<SColumnInfoData*>(taosArrayGet(out->pDataBlock, 0)), 0));
  }
}

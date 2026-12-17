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

void stubSetExecTaskOptStreamLocalBlocks() {
  static Stub stub;
  stub.set(setTaskScalarExtraInfo, qwtSetTaskScalarExtraInfo);
  stub.set(qExecTaskOpt, qwtExecTaskOptStreamLocalBlocks);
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
      stub.set(f.second, qwtExecTaskOptStreamLocalBlocks);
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
  stubSetExecTaskOptStreamLocalBlocks();
  stubSetPutDataBlock();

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

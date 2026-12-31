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
#include <deque>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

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
#include "../../executor/inc/executil.h"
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
extern "C" int32_t qwStartTwoPassRescanExec(QW_FPARAMS_DEF, SQWTaskCtx* ctx, SQWMsg* msg, bool* rspSent);
extern "C" int32_t qwIdleTestCheckInterval(SQWorker* mgmt);
extern "C" int32_t qwQuickRspFetchReq(QW_FPARAMS_DEF, SQWMsg* qwMsg,
                                      int32_t code);
extern "C" int32_t qwGetQueryResFromSink(QW_FPARAMS_DEF, SQWTaskCtx* ctx,
                                         int32_t outputShardId, uint64_t exchangeId,
                                         bool completeTask, int32_t maxBlocks,
                                         bool localRsp, int32_t* dataLen,
                                         int32_t* rawLen, void** rsp,
                                         SOutputData* output);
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
bool     qwtTestAutoFetch = false;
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
int32_t  qwtTestParaExecCount = 0;
int32_t  qwtTestParaEndCount = 0;
int32_t  qwtTestPlanDecodeCount = 0;
int32_t  qwtTestQueryRspCount = 0;
bool     qwtTestPlanParallelEnabled = false;
SRpcMsg  qwtCapturedParaMsg = {0};
int32_t  qwtCapturedParaQueueCount = 0;
constexpr int32_t qwtMaxCapturedParaMsgs = 16;
SRpcMsg           qwtCapturedParaMsgs[qwtMaxCapturedParaMsgs] = {};
int32_t           qwtCaptureParaQueueFailAt = -1;
constexpr int32_t qwtMaxCapturedFetchRsps = 4;
int32_t           qwtCapturedFetchRspCount = 0;
int32_t           qwtCapturedFetchRspCode[qwtMaxCapturedFetchRsps] = {};
void*             qwtCapturedFetchRspHandle[qwtMaxCapturedFetchRsps] = {};
int32_t  qwtTestStreamExecTaskOptCount = 0;
int32_t  qwtQuickFetchReplyCount = 0;
int32_t  qwtQuickFetchSinkReadCount = 0;
SRpcMsg  qwtQuickFetchReply = {0};

struct QwtCqSinkBlock {
  std::string payload;
  bool        complete = false;
  int32_t     code = TSDB_CODE_SUCCESS;

  QwtCqSinkBlock() = default;
  QwtCqSinkBlock(std::string payload_, bool complete_, int32_t code_)
      : payload(std::move(payload_)), complete(complete_), code(code_) {}
};

std::mutex                        qwtCqLock;
std::deque<QwtCqSinkBlock>        qwtCqSinkBlocks;
std::vector<std::vector<uint8_t>> qwtCqCapturedResponses;
std::vector<SRpcHandleInfo>       qwtCqCapturedConns;
std::vector<int32_t>              qwtCqCapturedCodes;
std::vector<SRpcHandleInfo>       qwtCqReleasedConns;
int32_t                           qwtCqSinkReadCount = 0;
int32_t                           qwtCqPrePhaseCount = 0;

SSubQueryMsg       qwtqueryMsg = {0};
uint8_t            qwtqueryMsgPayload[512] = {0};
uint8_t            qwtfetchMsgPayload[256] = {0};
SRpcMsg            qwtfetchRpc = {0};
SResFetchReq       qwtfetchMsg = {0};
std::vector<uint8_t> qwtQueryWire;
std::vector<uint8_t> qwtFetchWire;
SRpcMsg            qwtreadyRpc = {0};
SResReadyReq       qwtreadyMsg = {0};
SRpcMsg            qwtdropRpc = {0};
STaskDropReq       qwtdropMsg = {0};
SSchTasksStatusReq qwtstatusMsg = {0};

void qwtResetRequestQueues() {
  while (qwtTestQueryQueueNum > 0) {
    SRpcMsg *pMsg = qwtTestQueryQueue[qwtTestQueryQueueRIdx];
    qwtTestQueryQueue[qwtTestQueryQueueRIdx] = NULL;
    qwtTestQueryQueueRIdx = (qwtTestQueryQueueRIdx + 1) % qwtTestQueryQueueSize;
    --qwtTestQueryQueueNum;
    if (NULL != pMsg) {
      rpcFreeCont(pMsg->pCont);
      taosMemoryFree(pMsg);
    }
  }
  qwtTestQueryQueueRIdx = 0;
  qwtTestQueryQueueWIdx = 0;

  while (qwtTestFetchQueueNum > 0) {
    SRpcMsg *pMsg = qwtTestFetchQueue[qwtTestFetchQueueRIdx];
    qwtTestFetchQueue[qwtTestFetchQueueRIdx] = NULL;
    qwtTestFetchQueueRIdx = (qwtTestFetchQueueRIdx + 1) % qwtTestFetchQueueSize;
    --qwtTestFetchQueueNum;
    if (NULL != pMsg) {
      rpcFreeCont(pMsg->pCont);
      taosMemoryFree(pMsg);
    }
  }
  qwtTestFetchQueueRIdx = 0;
  qwtTestFetchQueueWIdx = 0;
}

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

void qwtBuildQueryReqMsg(SRpcMsg *queryRpc, bool paraPreprocessEnabled) {
  char plan[100] = {0};

  qwtqueryMsg = {};
  qwtqueryMsg.header.vgId = 1;
  qwtqueryMsg.queryId = atomic_add_fetch_64(&qwtTestQueryId, 1);
  qwtqueryMsg.sId = 1;
  qwtqueryMsg.taskId = 1;
  qwtqueryMsg.msgLen = sizeof(plan);
  qwtqueryMsg.msg = plan;
  qwtqueryMsg.paraPreprocessEnabled = paraPreprocessEnabled;

  int32_t msgLen = tSerializeSSubQueryMsg(NULL, 0, &qwtqueryMsg);
  if (msgLen <= 0 || msgLen > (int32_t)sizeof(qwtqueryMsgPayload) ||
      tSerializeSSubQueryMsg(qwtqueryMsgPayload, msgLen, &qwtqueryMsg) != msgLen) {
    TD_ALWAYS_ASSERT(0);
  }

  *queryRpc = {};
  queryRpc->msgType = TDMT_SCH_QUERY;
  queryRpc->pCont = qwtqueryMsgPayload;
  queryRpc->contLen = msgLen;
}

void qwtBuildQueryReqMsg(SRpcMsg *queryRpc) { qwtBuildQueryReqMsg(queryRpc, false); }

int32_t qwtPreprocessQueryMsg(void *mgmt, SRpcMsg *queryRpc) {
  int32_t qType = 0;
  return qWorkerPreprocessQueryMsg(mgmt, queryRpc, false, &qType);
}

void qwtBuildFetchReqMsg(SResFetchReq *fetchMsg, SRpcMsg *fetchRpc) {
  *fetchMsg = {};
  fetchMsg->header.vgId = 1;
  fetchMsg->sId = 1;
  fetchMsg->queryId = atomic_load_64(&qwtTestQueryId);
  fetchMsg->taskId = 1;

  int32_t msgLen = tSerializeSResFetchReq(NULL, 0, fetchMsg, false, false);
  if (msgLen <= 0 || msgLen > (int32_t)sizeof(qwtfetchMsgPayload) ||
      tSerializeSResFetchReq(qwtfetchMsgPayload, msgLen, fetchMsg, false, false) != msgLen) {
    TD_ALWAYS_ASSERT(0);
  }

  *fetchRpc = {};
  fetchRpc->msgType = TDMT_SCH_FETCH;
  fetchRpc->pCont = qwtfetchMsgPayload;
  fetchRpc->contLen = msgLen;
}

int qwtBuildDropReqMsg(STaskDropReq *dropMsg, SRpcMsg *dropRpc) {
  dropMsg->sId = 1;
  dropMsg->queryId = atomic_load_64(&qwtTestQueryId);
  dropMsg->taskId = 1;
  
  int32_t msgSize = tSerializeSTaskDropReq(NULL, 0, dropMsg);
  if (msgSize < 0) {
    return terrno;
  }
  
  char *msg = (char *)rpcMallocCont(msgSize);
  if (NULL == msg) {
    return terrno;
  }
  
  if (tSerializeSTaskDropReq(msg, msgSize, dropMsg) < 0) {
    rpcFreeCont(msg);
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

int32_t qwtMakeSubplan(SSubplan **subplan) {
  if (NULL == subplan) {
    return TSDB_CODE_INVALID_PARA;
  }

  *subplan = NULL;
  return nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, reinterpret_cast<SNode **>(subplan));
}

int32_t qwtStringToPlan(const char *str, SSubplan **subplan) {
  (void)str;
  return qwtMakeSubplan(subplan);
}

int32_t qwtMsgToPlan(const char *msg, int32_t len, SSubplan **subplan) {
  (void)msg;
  (void)len;
  int32_t code = qwtMakeSubplan(subplan);
  if (TSDB_CODE_SUCCESS == code) {
    ++qwtTestPlanDecodeCount;
    (*subplan)->para.enabled = qwtTestPlanParallelEnabled;
  }
  return code;
}

int32_t qwtPutReqToFetchQueue(void *node, struct SRpcMsg *pMsg) {
  taosWLockLatch(&qwtTestFetchQueueLock);
  struct SRpcMsg *newMsg = (struct SRpcMsg *)taosMemoryCalloc(1, sizeof(struct SRpcMsg));
  if (NULL == newMsg) {
    printf("malloc failed");
    TD_ALWAYS_ASSERT(0);
  }
  (void)memcpy(newMsg, pMsg, sizeof(struct SRpcMsg));
  if (pMsg->contLen > 0) {
    newMsg->pCont = rpcMallocCont(pMsg->contLen);
    if (NULL == newMsg->pCont) {
      taosMemoryFree(newMsg);
      taosWUnLockLatch(&qwtTestFetchQueueLock);
      return terrno;
    }
    TAOS_MEMCPY(newMsg->pCont, pMsg->pCont, pMsg->contLen);
  }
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

  if (TDMT_SCH_DROP_TASK == pMsg->msgType) {
    rpcFreeCont(pMsg->pCont);
    pMsg->pCont = NULL;
  }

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
  if (pMsg->contLen > 0) {
    newMsg->pCont = rpcMallocCont(pMsg->contLen);
    if (NULL == newMsg->pCont) {
      taosMemoryFree(newMsg);
      taosWUnLockLatch(&qwtTestQueryQueueLock);
      return terrno;
    }
    TAOS_MEMCPY(newMsg->pCont, pMsg->pCont, pMsg->contLen);
  }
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

  if (TDMT_SCH_QUERY_CONTINUE == pMsg->msgType) {
    rpcFreeCont(pMsg->pCont);
    pMsg->pCont = NULL;
  }

  if (tsem_post(&qwtTestQuerySem) < 0) {
    printf("tsem_post failed, errno:%d", errno);
    TD_ALWAYS_ASSERT(0);
  }

  return 0;
}

void qwtResetCapturedParaMsgs() {
  for (int32_t i = 0; i < qwtCapturedParaQueueCount; ++i) {
    rpcFreeCont(qwtCapturedParaMsgs[i].pCont);
    qwtCapturedParaMsgs[i] = {};
  }
  qwtCapturedParaMsg = {};
  qwtCapturedParaQueueCount = 0;
  qwtCaptureParaQueueFailAt = -1;
}

int32_t qwtCaptureParaQueue(void *node, EQueueType qtype, struct SRpcMsg *pMsg) {
  if (qtype != QUERY_QUEUE || pMsg == nullptr || pMsg->msgType != TDMT_SCH_QUERY_CONTINUE ||
      qwtCapturedParaQueueCount >= qwtMaxCapturedParaMsgs) {
    return TSDB_CODE_INVALID_PARA;
  }
  if (qwtCaptureParaQueueFailAt == qwtCapturedParaQueueCount) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  qwtCapturedParaMsgs[qwtCapturedParaQueueCount] = *pMsg;
  qwtCapturedParaMsg = *pMsg;
  ++qwtCapturedParaQueueCount;
  return TSDB_CODE_SUCCESS;
}

int32_t qwtInitStagedParaCtx(SQWTaskCtx *pCtx, SQWParaCtx *pParas, int32_t paraCount) {
  if (pCtx == nullptr || pParas == nullptr || paraCount <= 0) {
    return TSDB_CODE_INVALID_PARA;
  }

  pCtx->pParas = taosHashInit(paraCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  if (pCtx->pParas == nullptr) {
    return terrno;
  }
  pCtx->pParaOrder = taosArrayInit(paraCount, sizeof(int32_t));
  if (pCtx->pParaOrder == nullptr) {
    taosHashCleanup(pCtx->pParas);
    pCtx->pParas = nullptr;
    return terrno;
  }

  pCtx->activation = QW_TASK_ACTIVATING;
  pCtx->expectedParas = paraCount;
  for (int32_t i = 0; i < paraCount; ++i) {
    pParas[i].paraId = i;
    pParas[i].generation = (uint64_t)(i + 1);
    pParas[i].phase = QW_PARA_NEW;
    SQWParaCtx *pPara = &pParas[i];
    int32_t     code = taosHashPut(pCtx->pParas, &i, sizeof(i), &pPara, sizeof(pPara));
    if (code != TSDB_CODE_SUCCESS || taosArrayPush(pCtx->pParaOrder, &i) == nullptr) {
      taosHashCleanup(pCtx->pParas);
      taosArrayDestroy(pCtx->pParaOrder);
      pCtx->pParas = nullptr;
      pCtx->pParaOrder = nullptr;
      return code == TSDB_CODE_SUCCESS ? terrno : code;
    }
  }

  return TSDB_CODE_SUCCESS;
}

void qwtDestroyStagedParaCtx(SQWTaskCtx *pCtx) {
  if (pCtx == nullptr) {
    return;
  }
  taosHashCleanup(pCtx->pParas);
  taosArrayDestroy(pCtx->pParaOrder);
  pCtx->pParas = nullptr;
  pCtx->pParaOrder = nullptr;
}

void qwtSendReqToDnode(void *pVnode, struct SEpSet *epSet, struct SRpcMsg *pReq) {}

void qwtReleaseHandle(SRpcHandleInfo *pHandle, int8_t type, int32_t status) {
  (void)pHandle;
  (void)type;
  (void)status;
}

void qwtRegisterBrokenLinkArg(SRpcMsg *pMsg) {
  if (NULL != pMsg) {
    rpcFreeCont(pMsg->pCont);
    pMsg->pCont = NULL;
  }
}

int qwtRpcSendResponse(const SRpcMsg *pRsp) {
  int32_t code = 0;
  switch (pRsp->msgType) {
    case TDMT_SCH_QUERY_RSP:
    case TDMT_SCH_MERGE_QUERY_RSP: {
      SQueryTableRsp *rsp = (SQueryTableRsp *)pRsp->pCont;
      ++qwtTestQueryRspCount;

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
      } else if (qwtTestAutoFetch) {
        qwtBuildFetchReqMsg(&qwtfetchMsg, &qwtfetchRpc);
        code = qwtPutReqToFetchQueue((void *)0x1, &qwtfetchRpc);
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

      // Drop messages without a connection handle do not have a response.
      // The terminal fetch response is this test's completion boundary.
      qwtTestCaseFinished = true;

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

int qwtCaptureFetchResponse(const SRpcMsg* pRsp) {
  if (pRsp == nullptr || qwtCapturedFetchRspCount >= qwtMaxCapturedFetchRsps) {
    return TSDB_CODE_INVALID_PARA;
  }

  qwtCapturedFetchRspCode[qwtCapturedFetchRspCount] = pRsp->code;
  qwtCapturedFetchRspHandle[qwtCapturedFetchRspCount] = pRsp->info.handle;
  ++qwtCapturedFetchRspCount;
  rpcFreeCont(pRsp->pCont);
  return TSDB_CODE_SUCCESS;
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

int32_t qwtCreateExecTaskWithParam(void *tsdb, int32_t vgId, uint64_t taskId, struct SSubplan *pPlan,
                                   const SExecTaskPara *pPara, qTaskInfo_t *pTaskInfo, DataSinkHandle *handle,
                                   int8_t compressResult, char *sql, EOPTR_EXEC_MODEL model, SArray **subEndPoints,
                                   bool enableExplain) {
  (void)pPara;
  (void)enableExplain;
  return qwtCreateExecTask(tsdb, vgId, taskId, pPlan, pTaskInfo, handle, compressResult, sql, model, subEndPoints);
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

int32_t qwtExecTaskOpt(qTaskInfo_t tinfo, SArray *pResList, uint64_t *useconds, bool *hasMore,
                       SLocalFetch *pLocal, bool processOneBlock) {
  SSDataBlock *pRes = NULL;
  int32_t      code = qwtExecTask(tinfo, &pRes, useconds);
  if (TSDB_CODE_SUCCESS != code) {
    return code;
  }
  if (NULL != pRes && NULL == taosArrayPush(pResList, &pRes)) {
    taosMemoryFree(pRes);
    return terrno;
  }
  *hasMore = false;
  return TSDB_CODE_SUCCESS;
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

// Keep the executor runnable after the first block so qwExecParaTask reaches
// its sink-backpressure branch instead of treating the block as terminal.
int32_t qwtExecTaskOptOneBlockWithMore(qTaskInfo_t tinfo, SArray* pResList, uint64_t* useconds, bool* hasMore,
                                       SLocalFetch* pLocal, bool processOneBlock) {
  // qExecTaskOpt returns only blocks produced by the current executor slice.
  // Clear references from the previous mocked slice before returning a new
  // owned block to qwExecParaTask.
  taosArrayClear(pResList);
  int32_t code = qwtExecTaskOptOneBlock(tinfo, pResList, useconds, hasMore, pLocal, processOneBlock);
  if (TSDB_CODE_SUCCESS == code) {
    *hasMore = true;
  }
  return code;
}

int32_t qwtExecTaskOptFinish(qTaskInfo_t tinfo, SArray* pResList, uint64_t* useconds, bool* hasMore,
                             SLocalFetch* pLocal, bool processOneBlock) {
  ++qwtTestParaExecCount;
  *hasMore = false;
  return TSDB_CODE_SUCCESS;
}

int32_t qwtExecTaskOptStreamLocalBlocks(qTaskInfo_t tinfo, SArray* pResList, uint64_t* useconds, bool* hasMore,
                                        SLocalFetch* pLocal, bool processOneBlock) {
  // A local-block sink is identified by its callback alone: the plan decides that the root
  // transfers blocks, and qExecTaskOpt() enforces the two ends agree.
  if (NULL == pLocal || NULL == pLocal->putBlockFp) {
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
  // pTask is the producing task's handle, not an allocation: it is the identity the consumer
  // hands back to qReturnHandoffBlock(), so it must not be freed here.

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

int32_t qwtPutDataBlockByProducer(DataSinkProducerHandle producer, const SInputData *pInput, bool *pContinue) {
  if (NULL == producer) {
    return TSDB_CODE_INVALID_PARA;
  }

  return qwtPutDataBlock(reinterpret_cast<DataSinkHandle>(producer), pInput, pContinue);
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

int32_t qwtEndPutByProducer(DataSinkProducerHandle producer, uint64_t useconds) {
  if (NULL == producer) {
    return TSDB_CODE_INVALID_PARA;
  }
  ++qwtTestParaEndCount;
  qwtTestSinkQueryEnd = true;
  return TSDB_CODE_SUCCESS;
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

int32_t qwtGetOutputShard(DataSinkHandle sink, int32_t outputShardId, SOutputData *pOutput) {
  if (outputShardId != 0) {
    return TSDB_CODE_QRY_INVALID_INPUT;
  }

  return qwtGetDataBlock(sink, pOutput);
}

int32_t qwtGetOutputShardLength(DataSinkHandle sink, int32_t outputShardId, int64_t *pLen, int64_t *pRawLen,
                                bool *pQueryEnd) {
  if (outputShardId != 0 || NULL == pLen || NULL == pRawLen || NULL == pQueryEnd) {
    return TSDB_CODE_INVALID_PARA;
  }

  qwtGetDataLength(sink, pLen, pQueryEnd);
  *pRawLen = *pLen;
  return TSDB_CODE_SUCCESS;
}

void qwtDestroyDataSinker(DataSinkHandle handle) {}

int32_t qwtGetSinkFlags(DataSinkHandle handle, uint64_t *pFlags) {
  (void)handle;
  if (NULL == pFlags) {
    return TSDB_CODE_INVALID_PARA;
  }

  *pFlags = 0;
  return TSDB_CODE_SUCCESS;
}

int32_t qwtPrepareProducers(DataSinkHandle sink, int32_t expectedProducerCount) {
  return NULL != sink && expectedProducerCount == 1 ? TSDB_CODE_SUCCESS : TSDB_CODE_INVALID_PARA;
}

int32_t qwtRegisterProducer(DataSinkHandle sink, int32_t paraId, DataSinkProducerHandle *ppProducer) {
  if (NULL == sink || 0 != paraId || NULL == ppProducer) {
    return TSDB_CODE_INVALID_PARA;
  }
  *ppProducer = reinterpret_cast<DataSinkProducerHandle>(sink);
  return TSDB_CODE_SUCCESS;
}

void qwtReleaseProducer(DataSinkProducerHandle producer) { (void)producer; }

int32_t qwtGetQueueSize(void* mgmt, int32_t vgId, EQueueType qtype) {
  (void)mgmt;
  (void)vgId;
  (void)qtype;
  return 0;
}

bool qwtIsDynamicExecTask(qTaskInfo_t tinfo) {
  (void)tinfo;
  return false;
}

bool qwtIsNoQuickFreeTask(qTaskInfo_t tinfo) {
  (void)tinfo;
  return false;
}

int32_t qwtGetQueryTableSchemaVersion(qTaskInfo_t tinfo, char *dbName, int32_t dbNameBuffLen, char *tableName,
                                      int32_t tableNameBuffLen, int32_t *sversion, int32_t *tversion,
                                      int32_t *rversion, int32_t idx, bool *tbGet) {
  (void)tinfo;
  (void)dbName;
  (void)dbNameBuffLen;
  (void)tableName;
  (void)tableNameBuffLen;
  (void)sversion;
  (void)tversion;
  (void)rversion;
  (void)idx;
  if (NULL == tbGet) {
    return TSDB_CODE_INVALID_PARA;
  }

  *tbGet = false;
  return TSDB_CODE_SUCCESS;
}

static const uint64_t kQwtBorrowedExplainInfo = 0x12345678;

int32_t qwtGetExplainExecInfo(qTaskInfo_t tinfo, SArray *pExecInfoList) {
  (void)tinfo;
  if (NULL == pExecInfoList) {
    return TSDB_CODE_INVALID_PARA;
  }

  uint64_t* payload = (uint64_t*)taosMemoryMalloc(sizeof(kQwtBorrowedExplainInfo));
  if (NULL == payload) {
    return terrno;
  }
  *payload = kQwtBorrowedExplainInfo;
  SExplainExecInfo info = {};
  info.verboseLen = sizeof(kQwtBorrowedExplainInfo);
  info.verboseInfo = (void*)payload;
  if (NULL == taosArrayPush(pExecInfoList, &info)) {
    taosMemoryFree(payload);
    return terrno;
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qwtGetParaExplainExecInfo(qTaskInfo_t tinfo, SArray *pExecInfoList) {
  if (NULL == pExecInfoList) {
    return TSDB_CODE_INVALID_PARA;
  }

  uintptr_t handle = reinterpret_cast<uintptr_t>(tinfo);
  SExplainParaExecInfo info = {};
  if (handle == 0x202U) {
    info.taskId = 200;
    info.paraId = 1;
    info.paraGeneration = 4;
    info.operatorOrdinal = 8;
    info.inputShardId = 1;
  } else if (handle == 0x201U) {
    info.taskId = 100;
    info.paraId = 0;
    info.paraGeneration = 3;
    info.operatorOrdinal = 7;
    info.inputShardId = 0;
  } else {
    return TSDB_CODE_INVALID_PARA;
  }

  return NULL == taosArrayPush(pExecInfoList, &info) ? terrno : TSDB_CODE_SUCCESS;
}

void stubSetStringToPlan() {
  static Stub stub;
  stub.set(qStringToSubplan, qwtStringToPlan);
  stub.set(qMsgToSubplan, qwtMsgToPlan);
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

#ifdef WINDOWS
    AddrAny                       anyMsg;
    std::map<std::string, void *> msgResult;
    anyMsg.get_func_addr("qMsgToSubplan", msgResult);
#endif
#ifdef LINUX
    AddrAny                       anyMsg("libplanner.so");
    std::map<std::string, void *> msgResult;
    anyMsg.get_global_func_addr_dynsym("^qMsgToSubplan$", msgResult);
#endif
    for (const auto &f : msgResult) {
      stub.set(f.second, qwtMsgToPlan);
    }
  }
}

void qwtNoopReleaseHandle(SRpcHandleInfo* conn, int8_t type, int32_t code) {
  (void)conn;
  (void)type;
  (void)code;
}

void stubSetReleaseHandleNoop() {
  static Stub stub;
  stub.set(tmsgReleaseHandle, qwtNoopReleaseHandle);
}

void stubSetExecTask() {
  static Stub stub;
  stub.set(qExecTask, qwtExecTask);
  stub.set(qExecTaskOpt, qwtExecTaskOpt);
  stub.set(setTaskScalarExtraInfo, qwtSetTaskScalarExtraInfo);
  stub.set(dsPutDataBlockByProducer, qwtPutDataBlockByProducer);
  stub.set(dsEndPutByProducer, qwtEndPutByProducer);
  stub.set(dsGetOutputShard, qwtGetOutputShard);
  stub.set(dsGetOutputShardLength, qwtGetOutputShardLength);
  stub.set(dsPrepareProducers, qwtPrepareProducers);
  stub.set(dsRegisterProducer, qwtRegisterProducer);
  stub.set(dsReleaseProducer, qwtReleaseProducer);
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

    result.clear();
#ifdef WINDOWS
    any.get_func_addr("qExecTaskOpt", result);
#endif
#ifdef LINUX
    any.get_global_func_addr_dynsym("^qExecTaskOpt$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtExecTaskOpt);
    }

    result.clear();
#ifdef WINDOWS
    any.get_func_addr("setTaskScalarExtraInfo", result);
#endif
#ifdef LINUX
    any.get_global_func_addr_dynsym("^setTaskScalarExtraInfo$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtSetTaskScalarExtraInfo);
    }

    result.clear();
#ifdef WINDOWS
    any.get_func_addr("dsPutDataBlockByProducer", result);
#endif
#ifdef LINUX
    any.get_global_func_addr_dynsym("^dsPutDataBlockByProducer$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtPutDataBlockByProducer);
    }

    result.clear();
#ifdef WINDOWS
    any.get_func_addr("dsEndPutByProducer", result);
#endif
#ifdef LINUX
    any.get_global_func_addr_dynsym("^dsEndPutByProducer$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtEndPutByProducer);
    }

    result.clear();
#ifdef WINDOWS
    any.get_func_addr("dsGetOutputShard", result);
#endif
#ifdef LINUX
    any.get_global_func_addr_dynsym("^dsGetOutputShard$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtGetOutputShard);
    }

    result.clear();
#ifdef WINDOWS
    any.get_func_addr("dsGetOutputShardLength", result);
#endif
#ifdef LINUX
    any.get_global_func_addr_dynsym("^dsGetOutputShardLength$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtGetOutputShardLength);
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

void stubSetExecTaskOptOneBlockWithMore() {
  static Stub stub;
  stub.set(setTaskScalarExtraInfo, qwtSetTaskScalarExtraInfo);
  stub.set(qExecTaskOpt, qwtExecTaskOptOneBlockWithMore);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void*> result;
    any.get_func_addr("setTaskScalarExtraInfo", result);
    for (const auto& f : result) {
      stub.set(f.second, qwtSetTaskScalarExtraInfo);
    }
    result.clear();
    any.get_func_addr("qExecTaskOpt", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void*> result;
    any.get_global_func_addr_dynsym("^setTaskScalarExtraInfo$", result);
    for (const auto& f : result) {
      stub.set(f.second, qwtSetTaskScalarExtraInfo);
    }
    result.clear();
    any.get_global_func_addr_dynsym("^qExecTaskOpt$", result);
#endif
    for (const auto& f : result) {
      stub.set(f.second, qwtExecTaskOptOneBlockWithMore);
    }
  }
}

void stubSetExecTaskOptFinish() {
  static Stub stub;
  stub.set(setTaskScalarExtraInfo, qwtSetTaskScalarExtraInfo);
  stub.set(qExecTaskOpt, qwtExecTaskOptFinish);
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
      stub.set(f.second, qwtExecTaskOptFinish);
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
  stub.set(qCreateExecTaskWithParam, qwtCreateExecTaskWithParam);
  stub.set(dsGetSinkFlags, qwtGetSinkFlags);
  stub.set(qIsDynamicExecTask, qwtIsDynamicExecTask);
  stub.set(qIsNoQuickFreeTask, qwtIsNoQuickFreeTask);
  stub.set(qGetQueryTableSchemaVersion, qwtGetQueryTableSchemaVersion);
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

#ifdef WINDOWS
  AddrAny                       anyWithParam;
  std::map<std::string, void *> withParamResult;
  anyWithParam.get_func_addr("qCreateExecTaskWithParam", withParamResult);
#endif
#ifdef LINUX
  AddrAny                       anyWithParam("libexecutor.so");
  std::map<std::string, void *> withParamResult;
  anyWithParam.get_global_func_addr_dynsym("^qCreateExecTaskWithParam$", withParamResult);
#endif
  for (const auto &f : withParamResult) {
    stub.set(f.second, qwtCreateExecTaskWithParam);
  }

#ifdef WINDOWS
  AddrAny                       anySinkFlags;
  std::map<std::string, void *> sinkFlagsResult;
  anySinkFlags.get_func_addr("dsGetSinkFlags", sinkFlagsResult);
#endif
#ifdef LINUX
  AddrAny                       anySinkFlags("libexecutor.so");
  std::map<std::string, void *> sinkFlagsResult;
  anySinkFlags.get_global_func_addr_dynsym("^dsGetSinkFlags$", sinkFlagsResult);
#endif
  for (const auto &f : sinkFlagsResult) {
    stub.set(f.second, qwtGetSinkFlags);
  }

#ifdef WINDOWS
  AddrAny                       anyDynamicTask;
  std::map<std::string, void *> dynamicTaskResult;
  anyDynamicTask.get_func_addr("qIsDynamicExecTask", dynamicTaskResult);
#endif
#ifdef LINUX
  AddrAny                       anyDynamicTask("libexecutor.so");
  std::map<std::string, void *> dynamicTaskResult;
  anyDynamicTask.get_global_func_addr_dynsym("^qIsDynamicExecTask$", dynamicTaskResult);
#endif
  for (const auto &f : dynamicTaskResult) {
    stub.set(f.second, qwtIsDynamicExecTask);
  }

#ifdef WINDOWS
  AddrAny                       anyNoQuickFree;
  std::map<std::string, void *> noQuickFreeResult;
  anyNoQuickFree.get_func_addr("qIsNoQuickFreeTask", noQuickFreeResult);
#endif
#ifdef LINUX
  AddrAny                       anyNoQuickFree("libexecutor.so");
  std::map<std::string, void *> noQuickFreeResult;
  anyNoQuickFree.get_global_func_addr_dynsym("^qIsNoQuickFreeTask$", noQuickFreeResult);
#endif
  for (const auto &f : noQuickFreeResult) {
    stub.set(f.second, qwtIsNoQuickFreeTask);
  }

#ifdef WINDOWS
  AddrAny                       anySchemaVersion;
  std::map<std::string, void *> schemaVersionResult;
  anySchemaVersion.get_func_addr("qGetQueryTableSchemaVersion", schemaVersionResult);
#endif
#ifdef LINUX
  AddrAny                       anySchemaVersion("libexecutor.so");
  std::map<std::string, void *> schemaVersionResult;
  anySchemaVersion.get_global_func_addr_dynsym("^qGetQueryTableSchemaVersion$", schemaVersionResult);
#endif
  for (const auto &f : schemaVersionResult) {
    stub.set(f.second, qwtGetQueryTableSchemaVersion);
  }
}
}

void stubSetExplainExecInfo() {
  static Stub stub;
  stub.set(qGetExplainExecInfo, qwtGetExplainExecInfo);
  stub.set(qGetParaExplainExecInfo, qwtGetParaExplainExecInfo);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("qGetExplainExecInfo", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^qGetExplainExecInfo$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtGetExplainExecInfo);
    }

    result.clear();
#ifdef WINDOWS
    any.get_func_addr("qGetParaExplainExecInfo", result);
#endif
#ifdef LINUX
    any.get_global_func_addr_dynsym("^qGetParaExplainExecInfo$", result);
#endif
    for (const auto &f : result) {
      stub.set(f.second, qwtGetParaExplainExecInfo);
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

void stubSetEndPutByProducer() {
  static Stub stub;
  stub.set(dsEndPutByProducer, qwtEndPutByProducer);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void *> result;
    any.get_func_addr("dsEndPutByProducer", result);
#endif
#ifdef LINUX
    AddrAny                       any("libexecutor.so");
    std::map<std::string, void *> result;
    any.get_global_func_addr_dynsym("^dsEndPutByProducer$", result);
#endif
    for (const auto& f : result) {
      stub.set(f.second, qwtEndPutByProducer);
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

void stubSetCaptureFetchResponse() {
  static Stub stub;
  stub.set(rpcSendResponse, qwtCaptureFetchResponse);
  {
#ifdef WINDOWS
    AddrAny                       any;
    std::map<std::string, void*> result;
    any.get_func_addr("rpcSendResponse", result);
#endif
#ifdef LINUX
    AddrAny                       any("libtransport.so");
    std::map<std::string, void*> result;
    any.get_global_func_addr_dynsym("^rpcSendResponse$", result);
#endif
    for (const auto& f : result) {
      stub.set(f.second, qwtCaptureFetchResponse);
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
    if (TSDB_CODE_SUCCESS == qwtPreprocessQueryMsg(mgmt, &queryRpc)) {
      (void)qWorkerProcessQueryMsg(mockPointer, mgmt, &queryRpc, 0); // ignore error
    }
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
    if (TSDB_CODE_SUCCESS == qwtPreprocessQueryMsg(mgmt, &queryRpc)) {
      (void)qwtPutReqToQueue((void *)0x1, QUERY_QUEUE, &queryRpc); //ignore error
    }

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

    rpcFreeCont(queryRpc->pCont);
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

    rpcFreeCont(fetchRpc->pCont);
    taosMemoryFree(fetchRpc);

    if (qwtTestStop && qwtTestFetchQueueNum <= 0 && qwtTestCaseFinished) {
      break;
    }
  }

  atomic_add_fetch_32(&qwtTestQuitThreadNum, 1);

  return NULL;
}

int32_t qwtQuickFetchEmptySink(QW_FPARAMS_DEF, SQWTaskCtx* ctx,
                               int32_t outputShardId, uint64_t exchangeId,
                               bool completeTask, int32_t maxBlocks,
                               bool localRsp, int32_t* dataLen,
                               int32_t* rawLen, void** rsp,
                               SOutputData* output) {
  ++qwtQuickFetchSinkReadCount;
  *dataLen = 0;
  *rawLen = 0;
  *rsp = nullptr;
  *output = {};
  return TSDB_CODE_SUCCESS;
}

int32_t qwtCqSink(QW_FPARAMS_DEF, SQWTaskCtx* ctx, int32_t outputShardId, uint64_t exchangeId,
                  bool completeTask, int32_t maxBlocks, bool localRsp, int32_t* dataLen,
                  int32_t* rawLen, void** rsp, SOutputData* output) {
  (void)outputShardId;
  (void)exchangeId;
  (void)completeTask;
  (void)maxBlocks;
  (void)localRsp;
  QwtCqSinkBlock block;
  {
    std::lock_guard<std::mutex> lock(qwtCqLock);
    ++qwtCqSinkReadCount;
    if (!qwtCqSinkBlocks.empty()) {
      block = std::move(qwtCqSinkBlocks.front());
      qwtCqSinkBlocks.pop_front();
    }
  }

  *dataLen = 0;
  *rawLen = 0;
  *rsp = nullptr;
  output->bufStatus = block.complete ? DS_BUF_EMPTY : DS_BUF_FULL;
  output->queryEnd = block.complete;
  output->numOfRows = block.payload.empty() ? 0 : 1;
  output->numOfBlocks = block.payload.empty() ? 0 : 1;
  output->numOfCols = block.payload.empty() ? 0 : 1;
  output->precision = TSDB_TIME_PRECISION_NANO;
  if (block.code != TSDB_CODE_SUCCESS) {
    return block.code;
  }

  SRetrieveTableRsp* pRsp =
      static_cast<SRetrieveTableRsp*>(rpcMallocCont(sizeof(SRetrieveTableRsp) + block.payload.size()));
  if (pRsp == nullptr) {
    return terrno;
  }
  memset(pRsp, 0, sizeof(*pRsp) + block.payload.size());
  pRsp->completed = block.complete;
  pRsp->numOfRows = block.payload.empty() ? 0 : 1;
  pRsp->numOfBlocks = block.payload.empty() ? 0 : 1;
  pRsp->numOfCols = block.payload.empty() ? 0 : 1;
  pRsp->precision = TSDB_TIME_PRECISION_NANO;
  if (!block.payload.empty()) {
    memcpy(pRsp->data, block.payload.data(), block.payload.size());
  }
  *dataLen = static_cast<int32_t>(block.payload.size());
  *rawLen = *dataLen;
  *rsp = pRsp;
  return TSDB_CODE_SUCCESS;
}

int32_t qwtCqPrePhase(QW_FPARAMS_DEF, int8_t phase, SQWPhaseInput* input, SQWPhaseOutput* output) {
  std::lock_guard<std::mutex> lock(qwtCqLock);
  ++qwtCqPrePhaseCount;
  return TSDB_CODE_SUCCESS;
}

int32_t qwtCqCaptureReply(SQWTaskCtx* ctx, int32_t rspType, SRpcHandleInfo* conn,
                          void* rsp, int32_t dataLen, int32_t code) {
  std::lock_guard<std::mutex> lock(qwtCqLock);
  qwtCqCapturedCodes.push_back(code);
  if (rsp != nullptr) {
    const auto* bytes = static_cast<const uint8_t*>(rsp);
    qwtCqCapturedResponses.emplace_back(bytes, bytes + sizeof(SRetrieveTableRsp) + dataLen);
    qwtCqCapturedConns.push_back(*conn);
  }
  if (rsp != nullptr) {
    rpcFreeCont(rsp);
  }
  return TSDB_CODE_SUCCESS;
}

int32_t qwtCqCaptureReplyFail(SQWTaskCtx* ctx, int32_t rspType, SRpcHandleInfo* conn,
                              void* rsp, int32_t dataLen, int32_t code) {
  if (rsp != nullptr) {
    rpcFreeCont(rsp);
  }
  return TSDB_CODE_RPC_NETWORK_UNAVAIL;
}

void* qwtCqFailRpcMalloc(int32_t size) {
  (void)size;
  terrno = TSDB_CODE_OUT_OF_MEMORY;
  return nullptr;
}

void qwtCqCaptureReleasedHandle(SRpcHandleInfo* conn, int8_t type, int32_t code) {
  (void)type;
  (void)code;
  std::lock_guard<std::mutex> lock(qwtCqLock);
  if (conn != nullptr) {
    qwtCqReleasedConns.push_back(*conn);
  }
}

void qwtResetCqState(const std::vector<QwtCqSinkBlock>& blocks) {
  std::lock_guard<std::mutex> lock(qwtCqLock);
  qwtCqSinkBlocks.assign(blocks.begin(), blocks.end());
  qwtCqCapturedResponses.clear();
  qwtCqCapturedConns.clear();
  qwtCqCapturedCodes.clear();
  qwtCqReleasedConns.clear();
  qwtCqSinkReadCount = 0;
  qwtCqPrePhaseCount = 0;
}

void qwtInstallCqStubs(Stub* stub) {
  stub->set(qwHandlePrePhaseEvents, qwtCqPrePhase);
  stub->set(qwHandlePostPhaseEvents, qwtCqPrePhase);
  stub->set(qwGetQueryResFromSink, qwtCqSink);
  stub->set(qwBuildAndSendFetchRsp, qwtCqCaptureReply);
}

SResFetchReq qwtMakeCqFetch(uint64_t seq, SRpcHandleInfo conn,
                            int8_t role = CQ_FETCH_ROLE_ROOT) {
  SResFetchReq req = {};
  req.sId = 11;
  req.queryId = 12;
  req.clientId = 13;
  req.taskId = 14;
  req.execId = 15;
  req.cqMode = CQ_QUERY_MODE_DISPATCH;
  req.cqVersion = CQ_PROTOCOL_VERSION;
  req.cqStartupId = 0;
  req.cqFetchSeq = seq;
  req.cqFetchRole = role;
  req.header.contLen = sizeof(req);
  return req;
}

void qwtInitCqContext(SQWorker* mgmt, SQWTaskCtx* ctx, SRpcHandleInfo conn) {
  mgmt->cqStartupId = qWorkerGetCqStartupId();
  mgmt->ctxHash =
      taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY),
                   false, HASH_NO_LOCK);
  ASSERT_NE(nullptr, mgmt->ctxHash);
  ctx->queryRsped = true;
  ctx->taskType = TASK_TYPE_QUERY;
  ctx->needFetch = true;
  ctx->fetchMsgType = TDMT_SCH_CQ_FETCH;
  ctx->dataConnInfo = conn;
  ctx->cqMode = CQ_QUERY_MODE_DISPATCH;
  ctx->cqVersion = CQ_PROTOCOL_VERSION;
  ctx->cqStartupId = qWorkerGetCqStartupIdFor(mgmt);
  char key[sizeof(uint64_t) * 3 + sizeof(int32_t)] = {};
  QW_SET_QTID(key, 12, 13, 14, 15);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            taosHashPut(mgmt->ctxHash, key, sizeof(key), ctx, sizeof(*ctx)));
}

int32_t qwtProcessCqFetch(SQWorker* mgmt, SResFetchReq* req,
                          const SRpcHandleInfo& conn) {
  req->cqStartupId = qWorkerGetCqStartupIdFor(mgmt);
  SQWMsg msg = {};
  msg.msgType = TDMT_SCH_CQ_FETCH;
  msg.req = req;
  msg.connInfo = conn;
  return qwProcessFetch(mgmt, req->sId, req->queryId, req->clientId,
                        req->taskId, 0, req->execId, &msg);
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
    stub.set(dsGetOutputShardLength, +[](DataSinkHandle handle, int32_t, int64_t* len, int64_t* rawLen,
                                         bool* end) -> int32_t {
      auto* sink = static_cast<SubquerySink*>(handle);
      *len = *rawLen = sink->available ? 1 : 0;
      *end = false;
      return 0;
    });
    stub.set(dsGetOutputShardLengthForConsumer,
             +[](DataSinkHandle handle, int32_t, uint64_t, int64_t* len, int64_t* rawLen, bool* end) -> int32_t {
               auto* sink = static_cast<SubquerySink*>(handle);
               *len = *rawLen = sink->available ? 1 : 0;
               *end = false;
               return 0;
             });
    stub.set(dsGetOutputShard, +[](DataSinkHandle handle, int32_t, SOutputData* output) -> int32_t {
      auto* sink = static_cast<SubquerySink*>(handle);
      output->pData[0] = ++sink->blocksRead;
      output->queryEnd = sink->blocksRead == 2;
      output->bufStatus = output->queryEnd ? DS_BUF_EMPTY : DS_BUF_FULL;
      output->numOfRows = 1;
      return 0;
    });
    stub.set(dsGetOutputShardForConsumer,
             +[](DataSinkHandle handle, int32_t, uint64_t, SOutputData* output) -> int32_t {
               auto* sink = static_cast<SubquerySink*>(handle);
               output->pData[0] = ++sink->blocksRead;
               output->queryEnd = sink->blocksRead == 2;
               output->bufStatus = output->queryEnd ? DS_BUF_EMPTY : DS_BUF_FULL;
               output->numOfRows = 1;
               return 0;
             });
    stub.set(dsDestroyDataSinker, qwtDestroyDataSinker);
    stub.set(dsGetSinkFlags, +[](DataSinkHandle, uint64_t* flags) -> int32_t {
      *flags = 0;
      return 0;
    });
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
    stub.set(qwBuildAndSendFetchRspEx, +[](SQWTaskCtx* ctx, int32_t, SRpcHandleInfo* conn, void* msg,
                                            int32_t len, int32_t code, SOutputData*) -> int32_t {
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

  static int32_t FetchResult(QW_FPARAMS_DEF, SQWTaskCtx* ctx, int32_t outputShardId,
                             uint64_t exchangeId, bool completeTask, int32_t maxBlocks,
                             bool localRsp, int32_t* dataLen,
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
  ASSERT_EQ(0, qWorkerProcessLocalFetch(&worker, 5, 1, 2, 3, 0, 4, 0, 0, 0, &rsp, nullptr));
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

TEST(cqFetchTest, quickFetchCompletesCqSequenceAndCachesResponse) {
  SQWorker mgmt = {0};
  mgmt.ctxHash = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  ASSERT_NE(nullptr, mgmt.ctxHash);
  uint64_t qId = 11, cId = 12, tId = 13;
  int32_t eId = 14;
  char key[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(key, qId, cId, tId, eId);
  SQWTaskCtx ctx = {0};
  ctx.cqMode = CQ_QUERY_MODE_DISPATCH;
  ctx.cqStartupId = 9;
  ctx.cqFetchRole = CQ_FETCH_ROLE_ROOT;
  ctx.cqHasSequence = true;
  ctx.cqExpectedSeq = 1;
  ctx.cqInFlight = true;
  ctx.cqInFlightSeq = 1;
  ctx.cqReplyConnInfo.handle = (void*)0x2;
  ctx.sinkHandle = (DataSinkHandle)0x1;
  ctx.fetchMsgType = TDMT_SCH_CQ_FETCH;
  ctx.dataConnInfo.handle = (void*)0x2;
  QW_SET_EVENT_RECEIVED(&ctx, QW_EVENT_FETCH);
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(mgmt.ctxHash, key, sizeof(key), &ctx, sizeof(ctx)));

  Stub stub;
  stub.set(qwGetQueryResFromSink, qwtCqSink);
  stub.set(rpcSendResponse, qwtCaptureQuickFetchReply);
  qwtResetCqState({{"quick-batch-1", false, TSDB_CODE_SUCCESS}});
  qwtQuickFetchReplyCount = 0;
  int32_t savedPolicy = tsQueryRspPolicy;
  tsQueryRspPolicy = QUERY_RSP_POLICY_QUICK;
  SQWMsg msg = {0};
  EXPECT_EQ(TSDB_CODE_SUCCESS,
            qwQuickRspFetchReq(&mgmt, 5, qId, cId, tId, 0, eId, &msg, TSDB_CODE_SUCCESS));
  EXPECT_EQ(1, qwtCqSinkReadCount);
  EXPECT_EQ(1, qwtQuickFetchReplyCount);
  EXPECT_EQ(TDMT_SCH_CQ_FETCH_RSP, qwtQuickFetchReply.msgType);
  auto* stored = static_cast<SQWTaskCtx*>(taosHashGet(mgmt.ctxHash, key, sizeof(key)));
  ASSERT_NE(nullptr, stored);
  EXPECT_TRUE(QW_EVENT_PROCESSED(stored, QW_EVENT_FETCH));
  EXPECT_FALSE(stored->cqInFlight);
  EXPECT_EQ(1, stored->cqCachedSeq);
  ASSERT_NE(nullptr, stored->cqCachedRsp);
  qwCqFetchClearCache(stored);
  tsQueryRspPolicy = savedPolicy;
  taosHashCleanup(mgmt.ctxHash);
}

TEST(cqFetchTest, cqueryExecutionErrorAbortsInFlightAndReturnsActualCode) {
  SQWorker worker = {};
  SQWTaskCtx seed = {};
  SRpcHandleInfo conn = {};
  conn.handle = reinterpret_cast<void*>(0x210);
  qwtInitCqContext(&worker, &seed, conn);
  char key[sizeof(uint64_t) * 3 + sizeof(int32_t)] = {};
  QW_SET_QTID(key, 12, 13, 14, 15);
  auto* ctx = static_cast<SQWTaskCtx*>(taosHashGet(worker.ctxHash, key, sizeof(key)));
  ASSERT_NE(nullptr, ctx);

  Stub stub;
  qwtInstallCqStubs(&stub);
  qwtResetCqState({});

  SResFetchReq request = qwtMakeCqFetch(1, conn);
  request.cqStartupId = qWorkerGetCqStartupIdFor(&worker);
  EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
  void* replay = nullptr;
  int32_t replayLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(ctx, &request, &conn, &action, &replay, &replayLen));
  ASSERT_EQ(QW_CQ_FETCH_EXECUTE, action);
  ASSERT_TRUE(ctx->cqInFlight);

  SQWMsg msg = {};
  msg.connInfo = conn;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwHandleCqFetchError(ctx, &msg, TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR, 1));
  EXPECT_FALSE(ctx->cqInFlight);
  ASSERT_EQ(1u, qwtCqCapturedCodes.size());
  EXPECT_EQ(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR, qwtCqCapturedCodes[0]);
  taosHashCleanup(worker.ctxHash);
}

TEST(cqFetchTest, quickFetchCloneOomClearsInFlightForRetry) {
  SQWorker mgmt = {0};
  mgmt.ctxHash = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_NO_LOCK);
  ASSERT_NE(nullptr, mgmt.ctxHash);
  uint64_t qId = 21, cId = 22, tId = 23;
  int32_t eId = 24;
  char key[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {0};
  QW_SET_QTID(key, qId, cId, tId, eId);
  SQWTaskCtx ctx = {0};
  ctx.cqMode = CQ_QUERY_MODE_DISPATCH;
  ctx.cqStartupId = 9;
  ctx.cqFetchRole = CQ_FETCH_ROLE_ROOT;
  ctx.cqHasSequence = true;
  ctx.cqExpectedSeq = 1;
  ctx.cqInFlight = true;
  ctx.cqInFlightSeq = 1;
  ctx.cqReplyConnInfo.handle = (void*)0x2;
  ctx.sinkHandle = (DataSinkHandle)0x1;
  ctx.fetchMsgType = TDMT_SCH_CQ_FETCH;
  ctx.dataConnInfo.handle = (void*)0x2;
  QW_SET_EVENT_RECEIVED(&ctx, QW_EVENT_FETCH);
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(mgmt.ctxHash, key, sizeof(key), &ctx, sizeof(ctx)));

  Stub stub;
  stub.set(qwGetQueryResFromSink, qwtCqSink);
  stub.set(rpcSendResponse, qwtCaptureQuickFetchReply);
  stub.set(rpcMallocCont, qwtCqFailRpcMalloc);
  qwtResetCqState({{"quick-batch-1", false, TSDB_CODE_SUCCESS}});
  qwtQuickFetchReplyCount = 0;
  int32_t savedPolicy = tsQueryRspPolicy;
  tsQueryRspPolicy = QUERY_RSP_POLICY_QUICK;
  SQWMsg msg = {0};
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY,
            qwQuickRspFetchReq(&mgmt, 5, qId, cId, tId, 0, eId, &msg, TSDB_CODE_SUCCESS));
  EXPECT_EQ(1, qwtCqSinkReadCount);
  EXPECT_EQ(0, qwtQuickFetchReplyCount);
  auto* stored = static_cast<SQWTaskCtx*>(taosHashGet(mgmt.ctxHash, key, sizeof(key)));
  ASSERT_NE(nullptr, stored);
  EXPECT_FALSE(stored->cqInFlight);
  EXPECT_EQ(nullptr, stored->cqCachedRsp);
  tsQueryRspPolicy = savedPolicy;
  taosHashCleanup(mgmt.ctxHash);
}

TEST(cqFetchTest, duplicateSequenceReplaysWithoutAdvancingSink) {
  SQWorker worker = {};
  SQWTaskCtx ctx = {};
  SRpcHandleInfo conn = {};
  conn.handle = reinterpret_cast<void*>(0x100);
  qwtInitCqContext(&worker, &ctx, conn);
  SResFetchReq request = qwtMakeCqFetch(1, conn);
  request.cqStartupId = qWorkerGetCqStartupIdFor(&worker);
  EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
  void* response = nullptr;
  int32_t dataLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(&ctx, &request, &conn, &action, &response, &dataLen));
  const char payload[] = "batch-1";
  void* rsp = rpcMallocCont(sizeof(SRetrieveTableRsp) + sizeof(payload));
  ASSERT_NE(nullptr, rsp);
  memset(rsp, 0, sizeof(SRetrieveTableRsp) + sizeof(payload));
  memcpy(reinterpret_cast<char*>(rsp) + sizeof(SRetrieveTableRsp), payload, sizeof(payload));
  SRpcHandleInfo reply = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchComplete(&ctx, 1, rsp, sizeof(payload), false, &response,
                              &dataLen, &reply));
  ASSERT_NE(nullptr, response);
  rpcFreeCont(response);

  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(&ctx, &request, &conn, &action, &response, &dataLen));
  EXPECT_EQ(QW_CQ_FETCH_REPLAY, action);
  ASSERT_NE(nullptr, response);
  EXPECT_EQ(0, memcmp(reinterpret_cast<char*>(response) + sizeof(SRetrieveTableRsp),
                      payload, sizeof(payload)));
  rpcFreeCont(response);
  qwCqFetchClearCache(&ctx);
  taosHashCleanup(worker.ctxHash);
}

TEST(cqFetchTest, firstSequenceMustStartAtOne) {
  SQWTaskCtx ctx = {};
  SRpcHandleInfo conn = {};
  conn.handle = reinterpret_cast<void*>(0x100);
  SResFetchReq first = qwtMakeCqFetch(5, conn);
  ctx.cqMode = CQ_QUERY_MODE_DISPATCH;
  ctx.cqVersion = CQ_PROTOCOL_VERSION;
  ctx.cqStartupId = 77;
  first.cqStartupId = 77;
  EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
  void* response = nullptr;
  int32_t responseLen = 0;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_STALE_STATE,
            qwCqFetchBegin(&ctx, &first, &conn, &action, &response, &responseLen));
  EXPECT_EQ(QW_CQ_FETCH_EXECUTE, action);
  EXPECT_EQ(nullptr, response);
  EXPECT_EQ(0, responseLen);
}

TEST(cqFetchTest, nextSequenceConsumesOneBlockAndRejectsJumps) {
  SQWorker worker = {};
  SQWTaskCtx ctx = {};
  SRpcHandleInfo conn = {};
  conn.handle = reinterpret_cast<void*>(0x100);
  qwtInitCqContext(&worker, &ctx, conn);

  auto complete = [&](uint64_t seq, const char* payload) {
    SResFetchReq request = qwtMakeCqFetch(seq, conn);
    request.cqStartupId = qWorkerGetCqStartupIdFor(&worker);
    EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
    void* response = nullptr;
    int32_t dataLen = 0;
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              qwCqFetchBegin(&ctx, &request, &conn, &action, &response, &dataLen));
    EXPECT_EQ(QW_CQ_FETCH_EXECUTE, action);
    void* rsp = rpcMallocCont(sizeof(SRetrieveTableRsp) + strlen(payload) + 1);
    EXPECT_NE(nullptr, rsp);
    if (rsp == nullptr) return;
    memset(rsp, 0, sizeof(SRetrieveTableRsp) + strlen(payload) + 1);
    memcpy(reinterpret_cast<char*>(rsp) + sizeof(SRetrieveTableRsp), payload,
           strlen(payload) + 1);
    SRpcHandleInfo reply = {};
    EXPECT_EQ(TSDB_CODE_SUCCESS,
              qwCqFetchComplete(&ctx, seq, rsp, strlen(payload) + 1, false,
                                &response, &dataLen, &reply));
    if (response != nullptr) rpcFreeCont(response);
  };
  complete(1, "batch-1");

  SResFetchReq skipped = qwtMakeCqFetch(3, conn);
  skipped.cqStartupId = qWorkerGetCqStartupIdFor(&worker);
  EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
  void* response = nullptr;
  int32_t dataLen = 0;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_STALE_STATE,
            qwCqFetchBegin(&ctx, &skipped, &conn, &action, &response, &dataLen));
  complete(2, "batch-2");
  complete(3, "batch-3");
  qwCqFetchClearCache(&ctx);
  taosHashCleanup(worker.ctxHash);
}

TEST(cqFetchTest, completedEofResponseIsReplayedWithoutReadingSinkAgain) {
  SQWorker worker = {};
  SQWTaskCtx ctx = {};
  SRpcHandleInfo conn = {};
  conn.handle = reinterpret_cast<void*>(0x100);
  qwtInitCqContext(&worker, &ctx, conn);
  Stub stub;
  qwtInstallCqStubs(&stub);
  qwtResetCqState({});

  SResFetchReq request = qwtMakeCqFetch(1, conn);
  request.cqStartupId = qWorkerGetCqStartupIdFor(&worker);
  EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
  void* response = nullptr;
  int32_t dataLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(&ctx, &request, &conn, &action, &response, &dataLen));
  void* rsp = rpcMallocCont(sizeof(SRetrieveTableRsp));
  ASSERT_NE(nullptr, rsp);
  memset(rsp, 0, sizeof(SRetrieveTableRsp));
  reinterpret_cast<SRetrieveTableRsp*>(rsp)->completed = true;
  SRpcHandleInfo reply = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchComplete(&ctx, 1, rsp, 0, true, &response, &dataLen, &reply));
  rpcFreeCont(response);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(&ctx, &request, &conn, &action, &response, &dataLen));
  EXPECT_EQ(QW_CQ_FETCH_REPLAY, action);
  EXPECT_TRUE(reinterpret_cast<const SRetrieveTableRsp*>(response)->completed);
  rpcFreeCont(response);
  qwCqFetchClearCache(&ctx);
  taosHashCleanup(worker.ctxHash);
}

TEST(cqFetchTest, sendFailureKeepsCompleteResponseForSameSequenceReplay) {
  SQWorker worker = {};
  SQWTaskCtx ctx = {};
  SRpcHandleInfo conn = {};
  conn.handle = reinterpret_cast<void*>(0x100);
  qwtInitCqContext(&worker, &ctx, conn);
  Stub stub;
  qwtInstallCqStubs(&stub);
  qwtResetCqState({});

  SResFetchReq request = qwtMakeCqFetch(1, conn);
  request.cqStartupId = qWorkerGetCqStartupIdFor(&worker);
  EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
  void* response = nullptr;
  int32_t dataLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(&ctx, &request, &conn, &action, &response, &dataLen));
  void* rsp = rpcMallocCont(sizeof(SRetrieveTableRsp) + 4);
  ASSERT_NE(nullptr, rsp);
  memset(rsp, 0, sizeof(SRetrieveTableRsp) + 4);
  SRpcHandleInfo reply = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchComplete(&ctx, 1, rsp, 4, false, &response, &dataLen, &reply));
  rpcFreeCont(response);  // Simulate a failed transport send.
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(&ctx, &request, &conn, &action, &response, &dataLen));
  EXPECT_EQ(QW_CQ_FETCH_REPLAY, action);
  rpcFreeCont(response);
  qwCqFetchClearCache(&ctx);
  taosHashCleanup(worker.ctxHash);
}

TEST(cqFetchTest, responseCloneOomKeepsOwnedCacheForRetry) {
  SQWorker worker = {};
  SQWTaskCtx ctx = {};
  SRpcHandleInfo conn = {};
  conn.handle = reinterpret_cast<void*>(0x100);
  qwtInitCqContext(&worker, &ctx, conn);

  SResFetchReq request = qwtMakeCqFetch(1, conn);
  request.cqStartupId = qWorkerGetCqStartupIdFor(&worker);
  EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
  void* replay = nullptr;
  int32_t replayLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(&ctx, &request, &conn, &action, &replay, &replayLen));
  EXPECT_EQ(QW_CQ_FETCH_EXECUTE, action);

  const char payload[] = "batch";
  void* rsp = rpcMallocCont(sizeof(SRetrieveTableRsp) + sizeof(payload));
  ASSERT_NE(nullptr, rsp);
  memset(rsp, 0, sizeof(SRetrieveTableRsp) + sizeof(payload));
  memcpy(reinterpret_cast<char*>(rsp) + sizeof(SRetrieveTableRsp), payload, sizeof(payload));

  Stub failAlloc;
  failAlloc.set(rpcMallocCont, qwtCqFailRpcMalloc);
  void* sendRsp = reinterpret_cast<void*>(0x1);
  int32_t sendLen = -1;
  SRpcHandleInfo replyConn = {};
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY,
            qwCqFetchComplete(&ctx, 1, rsp, sizeof(payload), false, &sendRsp,
                              &sendLen, &replyConn));
  EXPECT_EQ(nullptr, sendRsp);
  failAlloc.reset(rpcMallocCont);

  // The send copy could not be cloned, so the fetched response stays owned as the cache for this sequence.
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(&ctx, &request, &conn, &action, &replay, &replayLen));
  EXPECT_EQ(QW_CQ_FETCH_REPLAY, action);
  ASSERT_NE(nullptr, replay);
  EXPECT_EQ(replayLen, static_cast<int32_t>(sizeof(payload)));
  EXPECT_EQ(0, memcmp(reinterpret_cast<char*>(replay) + sizeof(SRetrieveTableRsp), payload, sizeof(payload)));
  rpcFreeCont(replay);
  replay = nullptr;

  SResFetchReq next = qwtMakeCqFetch(2, conn);
  next.cqStartupId = qWorkerGetCqStartupIdFor(&worker);
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(&ctx, &next, &conn, &action, &replay, &replayLen));
  EXPECT_EQ(QW_CQ_FETCH_EXECUTE, action);
  EXPECT_EQ(nullptr, replay);
  EXPECT_EQ(TSDB_CODE_SUCCESS, qwCqFetchAbort(&ctx, 2, &replyConn));
  qwCqFetchClearCache(&ctx);
}

TEST(cqFetchTest, duplicateInFlightSequenceUsesLatestConnectionWithoutLosingCache) {
  SQWorker worker = {};
  SQWTaskCtx ctx = {};
  SRpcHandleInfo conn1 = {};
  SRpcHandleInfo conn2 = {};
  conn1.handle = reinterpret_cast<void*>(0x100);
  conn2.handle = reinterpret_cast<void*>(0x200);
  qwtInitCqContext(&worker, &ctx, conn1);
  Stub stub;
  stub.set(tmsgReleaseHandle, qwtCqCaptureReleasedHandle);

  SResFetchReq request = qwtMakeCqFetch(1, conn1);
  request.cqStartupId = qWorkerGetCqStartupIdFor(&worker);
  EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
  void* response = nullptr;
  int32_t dataLen = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(&ctx, &request, &conn1, &action, &response, &dataLen));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(&ctx, &request, &conn2, &action, &response, &dataLen));
  EXPECT_EQ(QW_CQ_FETCH_PENDING, action);
  ASSERT_EQ(1u, qwtCqReleasedConns.size());
  EXPECT_EQ(conn1.handle, qwtCqReleasedConns[0].handle);

  void* rsp = rpcMallocCont(sizeof(SRetrieveTableRsp));
  ASSERT_NE(nullptr, rsp);
  memset(rsp, 0, sizeof(SRetrieveTableRsp));
  SRpcHandleInfo reply = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwCqFetchComplete(&ctx, 1, rsp, 0, true, &response, &dataLen, &reply));
  EXPECT_EQ(conn2.handle, reply.handle);
  ASSERT_NE(nullptr, response);
  rpcFreeCont(response);
  qwCqFetchClearCache(&ctx);
}

TEST(cqFetchTest, taskCleanupReleasesPendingCqFetchReply) {
  SQWorker worker = {};
  SQWTaskCtx ctx = {};
  SRpcHandleInfo conn = {};
  conn.handle = reinterpret_cast<void*>(0x100);
  conn.refId = 27;
  ctx.cqMode = CQ_QUERY_MODE_DISPATCH;
  ctx.cqVersion = CQ_PROTOCOL_VERSION;
  ctx.cqStartupId = 9;
  auto request = qwtMakeCqFetch(1, conn);
  request.cqStartupId = ctx.cqStartupId;
  EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
  void* response = nullptr;
  int32_t dataLen = 0;
  qwtResetCqState({});
  Stub stub;
  stub.set(tmsgReleaseHandle, qwtCqCaptureReleasedHandle);

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwCqFetchBegin(&ctx, &request, &conn, &action, &response, &dataLen));
  ASSERT_TRUE(ctx.cqInFlight);
  qwFreeTaskCtx(&worker, 0, 0, 0, 0, 0, 0, &ctx);
  ASSERT_EQ(1u, qwtCqReleasedConns.size());
  EXPECT_EQ(conn.refId, qwtCqReleasedConns[0].refId);
  EXPECT_EQ(nullptr, ctx.cqReplyConnInfo.handle);
}

TEST(cqFetchTest, droppedTaskRejectsFetchBeforeReadingSink) {
  SQWorker worker = {};
  SQWTaskCtx ctx = {};
  SRpcHandleInfo conn = {};
  conn.handle = reinterpret_cast<void*>(0x100);
  qwtInitCqContext(&worker, &ctx, conn);
  QW_SET_EVENT_RECEIVED(&ctx, QW_EVENT_DROP);

  SResFetchReq request = qwtMakeCqFetch(1, conn);
  request.cqStartupId = qWorkerGetCqStartupIdFor(&worker);
  EQWCqFetchAction action = QW_CQ_FETCH_EXECUTE;
  void* response = nullptr;
  int32_t dataLen = 0;
  EXPECT_NE(TSDB_CODE_SUCCESS,
            qwCqFetchBegin(&ctx, &request, &conn, &action, &response, &dataLen));
  taosHashCleanup(worker.ctxHash);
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

TEST(qwTaskLifecycleTest, completedRegularTaskDoesNotLeaveCompatParaTaskHandle) {
  SQWorker     mgmt = {0};
  SQWTaskCtx   ctx = {0};
  qTaskInfo_t  taskHandle = (qTaskInfo_t)0x1;
  int32_t      paraId = 0;
  SQWParaCtx*  pPara = (SQWParaCtx*)taosMemoryCalloc(1, sizeof(*pPara));

  ASSERT_NE(nullptr, pPara);
  ctx.pParas = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, ctx.pParas);
  ctx.pParaOrder = taosArrayInit(1, sizeof(int32_t));
  ASSERT_NE(nullptr, ctx.pParaOrder);

  pPara->taskHandle = taskHandle;
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(ctx.pParas, &paraId, sizeof(paraId), &pPara, sizeof(pPara)));
  ASSERT_NE(nullptr, taosArrayPush(ctx.pParaOrder, &paraId));

  qwtTestDestroyTaskCount = 0;
  stubSetDestroyTask();

  ctx.taskHandle = taskHandle;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwHandleTaskComplete(&mgmt, 0, 0, 0, 0, 0, 0, &ctx));
  ASSERT_EQ(nullptr, ctx.taskHandle);
  ASSERT_EQ(nullptr, pPara->taskHandle);
  ASSERT_EQ(1, qwtTestDestroyTaskCount);

  qwFreeTaskCtx(&mgmt, 0, 0, 0, 0, 0, 0, &ctx);
  ASSERT_EQ(1, qwtTestDestroyTaskCount);
  taosMemoryFree(pPara);
}

TEST(qwTaskLifecycleTest, retireReleasesEveryParallelExecutorAndItsPara) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  qTaskInfo_t primary = (qTaskInfo_t)0x1;
  qTaskInfo_t para1 = (qTaskInfo_t)0x2;
  qTaskInfo_t para2 = (qTaskInfo_t)0x3;
  int32_t     paraIds[3] = {0, 1, 2};
  SQWParaCtx* paras[3] = {(SQWParaCtx*)taosMemoryCalloc(1, sizeof(SQWParaCtx)),
                          (SQWParaCtx*)taosMemoryCalloc(1, sizeof(SQWParaCtx)),
                          (SQWParaCtx*)taosMemoryCalloc(1, sizeof(SQWParaCtx))};
  ASSERT_NE(nullptr, paras[0]);
  ASSERT_NE(nullptr, paras[1]);
  ASSERT_NE(nullptr, paras[2]);

  ctx.paraDesc.enabled = true;
  ctx.pParas = taosHashInit(4, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, ctx.pParas);
  ctx.pParaOrder = taosArrayInit(4, sizeof(int32_t));
  ASSERT_NE(nullptr, ctx.pParaOrder);

  // The compatibility para aliases the primary executor; the other two own one each.
  paras[0]->taskHandle = primary;
  paras[1]->taskHandle = para1;
  paras[2]->taskHandle = para2;
  paras[1]->phase = QW_PARA_BLOCKED;
  paras[2]->phase = QW_PARA_RUNNING;
  for (int32_t i = 0; i < 3; ++i) {
    paras[i]->paraId = paraIds[i];
    ASSERT_EQ(TSDB_CODE_SUCCESS,
              taosHashPut(ctx.pParas, &paraIds[i], sizeof(paraIds[i]), &paras[i], sizeof(paras[i])));
    ASSERT_NE(nullptr, taosArrayPush(ctx.pParaOrder, &paraIds[i]));
  }

  qwtTestDestroyTaskCount = 0;
  stubSetDestroyTask();
  ctx.taskHandle = primary;

  // Retiring an idle parallel task must free one executor per para, not only the primary one: the
  // point of retire is to give memory back, and the para executors are most of it.
  ASSERT_TRUE(qwStopTask(&mgmt, 1, 2, 3, 4, 0, 5, &ctx, false, TSDB_CODE_SCH_TIMEOUT_ERROR));
  ASSERT_EQ(nullptr, ctx.taskHandle);
  ASSERT_EQ(nullptr, paras[0]->taskHandle);
  ASSERT_EQ(nullptr, paras[1]->taskHandle);
  ASSERT_EQ(nullptr, paras[2]->taskHandle);
  ASSERT_EQ(QW_PARA_DROPPED, paras[1]->phase);
  ASSERT_EQ(QW_PARA_DROPPED, paras[2]->phase);
  ASSERT_EQ(3, qwtTestDestroyTaskCount);

  taosHashCleanup(ctx.pParas);
  taosArrayDestroy(ctx.pParaOrder);
  for (int32_t i = 0; i < 3; ++i) {
    taosMemoryFree(paras[i]);
  }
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
  ctx.blockTransfer = true;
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
  stubSetReleaseHandleNoop();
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
  msgCb.registerBrokenLinkArgFp = qwtRegisterBrokenLinkArg;
  msgCb.releaseHandleFp = qwtReleaseHandle;
  tmsgSetDefault(&msgCb);
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_EQ(code, 0);

  code = qwtPreprocessQueryMsg(mgmt, &queryRpc);
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);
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

TEST(qwPreprocessTest, disabledFlagPreservesLegacyResponseAndDefersPlanDecode) {
  void   *mgmt = NULL;
  void   *node = reinterpret_cast<void *>(static_cast<uintptr_t>(1));
  SRpcMsg queryRpc = {};
  int32_t oldQueryRspPolicy = tsQueryRspPolicy;

  qwtTestPlanDecodeCount = 0;
  qwtTestQueryRspCount = 0;
  qwtTestPlanParallelEnabled = false;
  tsQueryRspPolicy = QUERY_RSP_POLICY_QUICK;
  qwtBuildQueryReqMsg(&queryRpc, false);
  stubSetStringToPlan();
  stubSetRpcSendResponse();
  stubSetExecTask();
  stubSetCreateExecTask();
  stubSetDestroyTask();
  stubSetDestroyDataSinker();
  stubSetEndPut();
  stubSetPutDataBlock();

  SMsgCb msgCb = {};
  msgCb.mgmt = node;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  msgCb.registerBrokenLinkArgFp = qwtRegisterBrokenLinkArg;
  msgCb.releaseHandleFp = qwtReleaseHandle;
  tmsgSetDefault(&msgCb);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb));

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwtPreprocessQueryMsg(mgmt, &queryRpc));
  EXPECT_EQ(0, qwtTestPlanDecodeCount);
  EXPECT_EQ(1, qwtTestQueryRspCount);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qWorkerProcessQueryMsg(node, mgmt, &queryRpc, 0));
  EXPECT_EQ(1, qwtTestPlanDecodeCount);
  EXPECT_EQ(1, qwtTestQueryRspCount);

  qWorkerDestroy(&mgmt);
  tsQueryRspPolicy = oldQueryRspPolicy;
}

TEST(qwPreprocessTest, enabledFlagReusesPreprocessedPlan) {
  void   *mgmt = NULL;
  void   *node = reinterpret_cast<void *>(static_cast<uintptr_t>(1));
  SRpcMsg queryRpc = {};

  qwtTestPlanDecodeCount = 0;
  qwtTestQueryRspCount = 0;
  qwtTestPlanParallelEnabled = true;
  qwtBuildQueryReqMsg(&queryRpc, true);
  stubSetStringToPlan();
  stubSetRpcSendResponse();
  stubSetExecTask();
  stubSetCreateExecTask();
  stubSetDestroyTask();
  stubSetDestroyDataSinker();
  stubSetEndPutByProducer();
  stubSetPutDataBlock();

  SMsgCb msgCb = {};
  msgCb.mgmt = node;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  msgCb.registerBrokenLinkArgFp = qwtRegisterBrokenLinkArg;
  msgCb.releaseHandleFp = qwtReleaseHandle;
  tmsgSetDefault(&msgCb);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb));

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwtPreprocessQueryMsg(mgmt, &queryRpc));
  EXPECT_EQ(1, qwtTestPlanDecodeCount);
  EXPECT_EQ(0, qwtTestQueryRspCount);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qWorkerProcessQueryMsg(node, mgmt, &queryRpc, 0));
  EXPECT_EQ(1, qwtTestPlanDecodeCount);

  qWorkerDestroy(&mgmt);
  qwtTestPlanParallelEnabled = false;
}

TEST(qwPreprocessTest, enabledFlagRejectsNonParallelPlan) {
  void   *mgmt = NULL;
  void   *node = reinterpret_cast<void *>(static_cast<uintptr_t>(1));
  SRpcMsg queryRpc = {};

  qwtTestPlanDecodeCount = 0;
  qwtTestPlanParallelEnabled = false;
  qwtBuildQueryReqMsg(&queryRpc, true);
  stubSetStringToPlan();

  SMsgCb msgCb = {};
  msgCb.mgmt = node;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  msgCb.registerBrokenLinkArgFp = qwtRegisterBrokenLinkArg;
  msgCb.releaseHandleFp = qwtReleaseHandle;
  tmsgSetDefault(&msgCb);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb));

  EXPECT_EQ(TSDB_CODE_QRY_INVALID_MSG, qwtPreprocessQueryMsg(mgmt, &queryRpc));
  EXPECT_EQ(1, qwtTestPlanDecodeCount);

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
  stubSetReleaseHandleNoop();
  stubSetRpcSendResponse();

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  msgCb.registerBrokenLinkArgFp = qwtRegisterBrokenLinkArg;
  msgCb.releaseHandleFp = qwtReleaseHandle;
  tmsgSetDefault(&msgCb);
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_EQ(code, 0);

  code = qWorkerProcessDropMsg(mockPointer, mgmt, &dropRpc, 0);
  ASSERT_EQ(code, 0);

  code = qwtPreprocessQueryMsg(mgmt, &queryRpc);
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);
  code = qWorkerProcessQueryMsg(mockPointer, mgmt, &queryRpc, 0);
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);

  qWorkerDestroy(&mgmt);
}

static void qwtRandNoopSendRsp(SRpcMsg *pRsp) {
  (void)pRsp;
}

static void qwtRandNoopBrokenLinkArg(SRpcMsg *pRsp) {
  (void)pRsp;
}

static void qwtRandNoopReleaseHandle(SRpcHandleInfo *pHandle, int8_t type, int32_t status) {
  (void)pHandle;
  (void)type;
  (void)status;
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
  stubSetReleaseHandleNoop();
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
  msgCb.sendRspFp = qwtRandNoopSendRsp;
  msgCb.registerBrokenLinkArgFp = qwtRandNoopBrokenLinkArg;
  msgCb.releaseHandleFp = qwtRandNoopReleaseHandle;
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_EQ(code, 0);
  tmsgSetDefault(&msgCb);

  int32_t t = 0;
  int32_t maxr = 10001;
  while (true) {
    int32_t r = taosRand() % maxr;

    if (r >= 0 && r < maxr / 5) {
      printf("Query,%d\n", t++);
      qwtBuildQueryReqMsg(&queryRpc);
      if (TSDB_CODE_SUCCESS == qwtPreprocessQueryMsg(mgmt, &queryRpc)) {
        (void)qWorkerProcessQueryMsg(mockPointer, mgmt, &queryRpc, 0); //ignore error
      }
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
  stubSetReleaseHandleNoop();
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
  qwtResetRequestQueues();
  qwtTestStop = false;
  qwtTestCaseFinished = false;

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  code = qWorkerInit(NODE_TYPE_VNODE, 1, &mgmt, &msgCb);
  ASSERT_EQ(code, 0);

  TdThreadAttr thattr;
  (void)taosThreadAttrInit(&thattr); //ignore error

  ASSERT_EQ(TSDB_CODE_SUCCESS, tsem_init(&qwtTestFetchSem, 0, 0));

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
  qwtTestCaseFinished = true;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tsem_post(&qwtTestFetchSem));
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosThreadJoin(t1, NULL));
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosThreadJoin(t3, NULL));
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosThreadJoin(t4, NULL));
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosThreadJoin(t6, NULL));
  qwtResetRequestQueues();
  ASSERT_EQ(TSDB_CODE_SUCCESS, tsem_destroy(&qwtTestFetchSem));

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
  qwtResetRequestQueues();
  qwtTestStop = false;
  qwtTestAutoFetch = true;
  qwtTestQuitThreadNum = 0;

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  msgCb.registerBrokenLinkArgFp = qwtRegisterBrokenLinkArg;
  msgCb.releaseHandleFp = qwtReleaseHandle;
  tmsgSetDefault(&msgCb);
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
  qwtTestAutoFetch = false;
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
  qwtResetRequestQueues();
  qwtTestStop = false;
  qwtTestAutoFetch = true;
  qwtTestQuitThreadNum = 0;

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  msgCb.registerBrokenLinkArgFp = qwtRegisterBrokenLinkArg;
  msgCb.releaseHandleFp = qwtReleaseHandle;
  tmsgSetDefault(&msgCb);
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
  qwtTestAutoFetch = false;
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
  qwtResetRequestQueues();
  qwtTestStop = false;
  qwtTestAutoFetch = true;
  qwtTestQuitThreadNum = 0;

  SMsgCb msgCb = {0};
  msgCb.mgmt = (void *)mockPointer;
  msgCb.putToQueueFp = (PutToQueueFp)qwtPutReqToQueue;
  msgCb.registerBrokenLinkArgFp = qwtRegisterBrokenLinkArg;
  msgCb.releaseHandleFp = qwtReleaseHandle;
  tmsgSetDefault(&msgCb);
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
  qwtTestAutoFetch = false;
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
  qwtTestAutoFetch = true;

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
  qwtTestAutoFetch = false;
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

TEST(cqCapabilityTest, probeReturnsStableProcessIdentityWithoutRunningQuery) {
  void   *mgmt = NULL;
  int32_t code = qWorkerInit(NODE_TYPE_QNODE, QNODE_HANDLE, &mgmt, NULL);
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);
  ASSERT_NE(mgmt, nullptr);

  int64_t startupId = qWorkerGetCqStartupIdFor(mgmt);
  ASSERT_GT(startupId, 0);
  EXPECT_EQ(startupId, qWorkerGetCqStartupIdFor(mgmt));

  SCqWorkerCapabilityRsp response = {};
  EXPECT_EQ(TSDB_CODE_SUCCESS,
            qWorkerGetCqCapability(mgmt, CQ_WORKER_NODE_QNODE, QNODE_HANDLE,
                                   CQ_CAPABILITY_QUERY_EXECUTION, &response));
  EXPECT_EQ(CQ_WORKER_NODE_QNODE, response.nodeType);
  EXPECT_EQ(QNODE_HANDLE, response.nodeId);
  EXPECT_EQ(startupId, response.startupId);
  EXPECT_EQ(CQ_CAPABILITY_QUERY_EXECUTION, response.capabilities);
  EXPECT_EQ(0, ((SQWorker *)mgmt)->stat.msgStat.queryProcessed);
  EXPECT_EQ(0, ((SQWorker *)mgmt)->stat.msgStat.fetchProcessed);

  SSubQueryMsg query = {};
  query.cqMode = CQ_QUERY_MODE_DISPATCH;
  query.cqVersion = CQ_PROTOCOL_VERSION;
  query.cqStartupId = startupId;
  query.cqOriginalMsgType = TDMT_SCH_QUERY;
  EXPECT_EQ(TSDB_CODE_SUCCESS, qWorkerValidateCqQuery(mgmt, &query));
  query.cqStartupId = startupId + 1;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_STALE_STATE, qWorkerValidateCqQuery(mgmt, &query));

  SResFetchReq fetch = {};
  fetch.cqMode = CQ_QUERY_MODE_DISPATCH;
  fetch.cqVersion = CQ_PROTOCOL_VERSION;
  fetch.cqStartupId = startupId;
  fetch.cqFetchSeq = 1;
  fetch.cqFetchRole = CQ_FETCH_ROLE_ROOT;
  EXPECT_EQ(TSDB_CODE_SUCCESS, qWorkerValidateCqFetch(mgmt, &fetch));
  fetch.cqFetchSeq = 0;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_STALE_STATE, qWorkerValidateCqFetch(mgmt, &fetch));

  EXPECT_EQ(TSDB_CODE_TMQ_CQ_STALE_STATE,
            qWorkerGetCqCapability(mgmt, CQ_WORKER_NODE_VNODE, QNODE_HANDLE,
                                   CQ_CAPABILITY_QUERY_EXECUTION, &response));
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_NOT_SUPPORTED,
            qWorkerGetCqCapability(mgmt, CQ_WORKER_NODE_QNODE, QNODE_HANDLE,
                                   CQ_CAPABILITY_RELIABLE_FETCH, &response));
  qWorkerDestroy(&mgmt);

  ASSERT_EQ(TSDB_CODE_SUCCESS, qWorkerInit(NODE_TYPE_QNODE, QNODE_HANDLE, &mgmt, NULL));
  const int64_t restartedStartupId = qWorkerGetCqStartupIdFor(mgmt);
  EXPECT_GT(restartedStartupId, 0);
  EXPECT_NE(startupId, restartedStartupId);
  qWorkerDestroy(&mgmt);
}

TEST(cqCapabilityTest, stale_startup_is_rejected_before_query_execution) {
  void   *mgmt = NULL;
  int32_t code = qWorkerInit(NODE_TYPE_QNODE, QNODE_HANDLE, &mgmt, NULL);
  ASSERT_EQ(code, TSDB_CODE_SUCCESS);

  SSubQueryMsg query = {};
  query.header.vgId = QNODE_HANDLE;
  query.queryId = 11;
  query.clientId = 12;
  query.taskId = 13;
  query.cqMode = CQ_QUERY_MODE_DISPATCH;
  query.cqVersion = CQ_PROTOCOL_VERSION;
  query.cqStartupId = qWorkerGetCqStartupIdFor(mgmt) + 1;
  query.cqOriginalMsgType = TDMT_SCH_QUERY;
  query.subEndPoints = taosArrayInit(0, POINTER_BYTES);
  ASSERT_NE(nullptr, query.subEndPoints);

  int32_t length = tSerializeSSubQueryMsg(nullptr, 0, &query);
  ASSERT_GT(length, 0);
  std::vector<uint8_t> buffer(length);
  ASSERT_EQ(length, tSerializeSSubQueryMsg(buffer.data(), buffer.size(), &query));
  taosArrayDestroy(query.subEndPoints);

  SRpcMsg rpc = {};
  rpc.msgType = TDMT_SCH_CQ_QUERY;
  rpc.pCont = buffer.data();
  rpc.contLen = length;
  EXPECT_EQ(TSDB_CODE_TMQ_CQ_STALE_STATE,
            qWorkerProcessQueryMsg((void*)0x1, mgmt, &rpc, 0));
  EXPECT_EQ(0, ((SQWorker*)mgmt)->stat.msgStat.queryProcessed - 1);
  qWorkerDestroy(&mgmt);
}

TEST(qwParaExecTest, completesEveryParaBeforeTaskCompletion) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  SQWParaCtx  first = {0};
  SQWParaCtx  second = {0};
  SQWParaCtx* firstPtr = &first;
  SQWParaCtx* secondPtr = &second;
  int32_t     firstId = 0;
  int32_t     secondId = 1;

  qwtTestParaExecCount = 0;
  qwtTestParaEndCount = 0;
  stubSetExecTaskOptFinish();
  stubSetEndPutByProducer();
  stubSetRpcSendResponse();

  ctx.pParas = taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ASSERT_NE(ctx.pParas, nullptr);
  ctx.pParaOrder = taosArrayInit(2, sizeof(int32_t));
  ASSERT_NE(ctx.pParaOrder, nullptr);
  ctx.pReadyParas = taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ASSERT_NE(ctx.pReadyParas, nullptr);
  ctx.expectedParas = 2;
  ctx.activation = QW_TASK_ACTIVE;
  ctx.rspState = QW_RSP_WAIT_OUTPUT;
  ctx.queryMsgType = TDMT_SCH_QUERY;

  first.paraId = firstId;
  first.phase = QW_PARA_RUNNING;
  first.taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x101));
  first.producer = reinterpret_cast<DataSinkProducerHandle>(static_cast<uintptr_t>(0x201));
  second.paraId = secondId;
  second.phase = QW_PARA_RUNNING;
  second.taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x102));
  second.producer = reinterpret_cast<DataSinkProducerHandle>(static_cast<uintptr_t>(0x202));
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(ctx.pParas, &firstId, sizeof(firstId), &firstPtr, sizeof(firstPtr)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(ctx.pParas, &secondId, sizeof(secondId), &secondPtr, sizeof(secondPtr)));
  ASSERT_NE(taosArrayPush(ctx.pParaOrder, &firstId), nullptr);
  ASSERT_NE(taosArrayPush(ctx.pParaOrder, &secondId), nullptr);

  ctx.activeParaId = firstId;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwExecTask(&mgmt, 0, 0, 0, 0, 0, 0, &ctx, nullptr, false));
  ASSERT_FALSE(ctx.queryExecDone);
  ASSERT_EQ(QW_PARA_FINISHED, first.phase);
  ASSERT_EQ(QW_PARA_RUNNING, second.phase);
  ASSERT_EQ(1, ctx.outputReadyParas);
  ASSERT_EQ(1U, mgmt.stat.msgStat.paraFirstOutputReady);
  ASSERT_EQ(QW_RSP_WAIT_OUTPUT, ctx.rspState);
  ASSERT_FALSE(ctx.queryRsped);

  ctx.activeParaId = secondId;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwExecTask(&mgmt, 0, 0, 0, 0, 0, 0, &ctx, nullptr, false));
  ASSERT_TRUE(ctx.queryExecDone);
  ASSERT_EQ(QW_PARA_FINISHED, second.phase);
  ASSERT_EQ(2, ctx.outputReadyParas);
  ASSERT_EQ(2U, mgmt.stat.msgStat.paraFirstOutputReady);
  ASSERT_EQ(QW_RSP_SENT, ctx.rspState);
  ASSERT_TRUE(ctx.queryRsped);
  ASSERT_EQ(2, qwtTestParaExecCount);
  ASSERT_EQ(2, qwtTestParaEndCount);

  taosHashCleanup(ctx.pParas);
  taosArrayDestroy(ctx.pParaOrder);
  taosHashCleanup(ctx.pReadyParas);
}

TEST(qwParaExecTest, reportsCompleteSourceRangeForStaticRouteOutputShard) {
  SQWTaskCtx  ctx = {};
  SQWParaCtx  paras[3] = {};
  SParaRange  range = {};
  const int32_t paraCount = 3;

  ctx.paraDesc.outputMode = OUTPUT_SHARD_STATIC_ROUTE;
  ctx.pParas = taosHashInit(paraCount, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, ctx.pParas);
  for (int32_t i = 0; i < paraCount; ++i) {
    SQWParaCtx* para = &paras[i];
    para->paraId = i;
    para->inputShard.inputShardId = i;
    para->inputShard.range.type = PARA_EXEC_TABLE;
    para->inputShard.range.tableListVersion = 17;
    para->inputShard.range.range.ordinal.begin = i * 2;
    para->inputShard.range.range.ordinal.end = (i + 1) * 2;
    ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(ctx.pParas, &para->paraId, sizeof(para->paraId), &para, sizeof(para)));
  }

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwBuildOutputShardSourceRange(&ctx, 1, &range));
  EXPECT_EQ(PARA_EXEC_TABLE, range.type);
  EXPECT_EQ(17U, range.tableListVersion);
  EXPECT_EQ(0, range.range.ordinal.begin);
  EXPECT_EQ(6, range.range.ordinal.end);

  ctx.paraDesc.outputMode = OUTPUT_SHARD_KEEP_INPUT;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwBuildOutputShardSourceRange(&ctx, 1, &range));
  EXPECT_EQ(2, range.range.ordinal.begin);
  EXPECT_EQ(4, range.range.ordinal.end);

  ctx.paraDesc.outputMode = OUTPUT_SHARD_HASH_GROUP;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwBuildOutputShardSourceRange(&ctx, 1, &range));
  EXPECT_EQ(PARA_EXEC_TABLE, range.type);
  EXPECT_EQ(17U, range.tableListVersion);
  EXPECT_EQ(0, range.range.ordinal.begin);
  EXPECT_EQ(6, range.range.ordinal.end);
  taosHashCleanup(ctx.pParas);
}

TEST(qwParaExecTest, reportsSingleHashGroupProducerRangeForEveryOutputShard) {
  SQWTaskCtx  ctx = {};
  SQWParaCtx  para = {};
  SQWParaCtx* paraPtr = &para;
  SParaRange  range = {};

  ctx.paraDesc.outputMode = OUTPUT_SHARD_HASH_GROUP;
  ctx.pParas = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, ctx.pParas);

  para.paraId = 0;
  para.inputShard.inputShardId = 0;
  para.inputShard.range.type = PARA_EXEC_TABLE;
  para.inputShard.range.tableListVersion = 17;
  para.inputShard.range.range.ordinal.end = 1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(ctx.pParas, &para.paraId, sizeof(para.paraId), &paraPtr, sizeof(paraPtr)));

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwBuildOutputShardSourceRange(&ctx, 7, &range));
  EXPECT_EQ(PARA_EXEC_TABLE, range.type);
  EXPECT_EQ(17U, range.tableListVersion);
  EXPECT_EQ(0, range.range.ordinal.begin);
  EXPECT_EQ(1, range.range.ordinal.end);
  taosHashCleanup(ctx.pParas);
}

TEST(qwParaExecTest, rejectsNonContiguousStaticRouteSourceRanges) {
  SQWTaskCtx ctx = {};
  SQWParaCtx paras[2] = {};
  SParaRange range = {};

  ctx.paraDesc.outputMode = OUTPUT_SHARD_STATIC_ROUTE;
  ctx.pParas = taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, ctx.pParas);
  for (int32_t i = 0; i < 2; ++i) {
    SQWParaCtx* para = &paras[i];
    para->paraId = i;
    para->inputShard.inputShardId = i;
    para->inputShard.range.type = PARA_EXEC_TABLE;
    para->inputShard.range.tableListVersion = 17;
    para->inputShard.range.range.ordinal.begin = i * 3;
    para->inputShard.range.range.ordinal.end = i * 3 + 2;
    ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(ctx.pParas, &para->paraId, sizeof(para->paraId), &para, sizeof(para)));
  }

  ASSERT_EQ(TSDB_CODE_QRY_INVALID_INPUT, qwBuildOutputShardSourceRange(&ctx, 0, &range));
  taosHashCleanup(ctx.pParas);
}

TEST(qwParaExecTest, recordsSinkBackpressureBeforeParaCompletion) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  SQWParaCtx  para = {0};
  SQWParaCtx* paraPtr = &para;
  int32_t     paraId = 0;
  bool        queryStop = false;

  qwtTestSinkBlockNum = 0;
  qwtTestSinkMaxBlockNum = 1;
  qwtTestSinkQueryEnd = false;
  qwtTestParaEndCount = 0;
  stubSetExecTask();
  stubSetExecTaskOptOneBlockWithMore();

  ctx.pParas = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, ctx.pParas);
  ctx.pParaOrder = taosArrayInit(1, sizeof(int32_t));
  ASSERT_NE(nullptr, ctx.pParaOrder);
  ctx.expectedParas = 1;
  ctx.activeParaId = paraId;

  para.paraId = paraId;
  para.phase = QW_PARA_RUNNING;
  para.taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x301));
  para.producer = reinterpret_cast<DataSinkProducerHandle>(static_cast<uintptr_t>(0x401));
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(ctx.pParas, &paraId, sizeof(paraId), &paraPtr, sizeof(paraPtr)));
  ASSERT_NE(nullptr, taosArrayPush(ctx.pParaOrder, &paraId));

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwExecTask(&mgmt, 0, 0, 0, 0, 0, 0, &ctx, &queryStop, false));
  EXPECT_TRUE(queryStop);
  EXPECT_EQ(QW_PARA_BLOCKED, para.phase);
  EXPECT_FALSE(ctx.queryExecDone);
  EXPECT_EQ(1U, mgmt.stat.msgStat.paraSinkBackpressure);
  EXPECT_EQ(0, qwtTestParaEndCount);

  taosHashCleanup(ctx.pParas);
  taosArrayDestroy(ctx.pParaOrder);
  qwtTestSinkBlockNum = 0;
  qwtTestSinkMaxBlockNum = 0;
}

TEST(qwParaExecTest, yieldsFetchBoundParaAsBlockedBeforeParaCompletion) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  SQWParaCtx  para = {0};
  SQWParaCtx* paraPtr = &para;
  int32_t     paraId = 0;
  bool        queryStop = false;

  qwtTestSinkBlockNum = 0;
  qwtTestSinkMaxBlockNum = QW_DEFAULT_SHORT_RUN_TIMES + 1;
  qwtTestSinkQueryEnd = false;
  qwtTestParaEndCount = 0;
  stubSetExecTask();
  stubSetExecTaskOptOneBlockWithMore();

  ctx.needFetch = true;
  ctx.paraDesc.enabled = true;
  ctx.pParas = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, ctx.pParas);
  ctx.pParaOrder = taosArrayInit(1, sizeof(int32_t));
  ASSERT_NE(nullptr, ctx.pParaOrder);
  ctx.expectedParas = 1;
  ctx.activeParaId = paraId;

  para.paraId = paraId;
  para.phase = QW_PARA_RUNNING;
  para.taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x351));
  para.producer = reinterpret_cast<DataSinkProducerHandle>(static_cast<uintptr_t>(0x451));
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(ctx.pParas, &paraId, sizeof(paraId), &paraPtr, sizeof(paraPtr)));
  ASSERT_NE(nullptr, taosArrayPush(ctx.pParaOrder, &paraId));

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwExecTask(&mgmt, 0, 0, 0, 0, 0, 0, &ctx, &queryStop, false));
  EXPECT_TRUE(queryStop);
  EXPECT_EQ(QW_PARA_BLOCKED, para.phase);
  EXPECT_FALSE(ctx.queryExecDone);
  EXPECT_EQ(0U, mgmt.stat.msgStat.paraSinkBackpressure);
  EXPECT_EQ(0, qwtTestParaEndCount);

  taosHashCleanup(ctx.pParas);
  taosArrayDestroy(ctx.pParaOrder);
  qwtTestSinkBlockNum = 0;
  qwtTestSinkMaxBlockNum = 0;
}

TEST(qwParaExecTest, yieldsClassicSerialTaskBeforeCompletion) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  bool        queryStop = false;

  qwtTestSinkBlockNum = 0;
  qwtTestSinkMaxBlockNum = QW_DEFAULT_SHORT_RUN_TIMES + 1;
  qwtTestSinkQueryEnd = false;
  qwtTestParaEndCount = 0;
  Stub stub;
  stub.set(setTaskScalarExtraInfo, qwtSetTaskScalarExtraInfo);
  stub.set(qExecTaskOpt, qwtExecTaskOptOneBlockWithMore);
  stub.set(dsPutDataBlock, qwtPutDataBlock);
  stub.set(dsEndPut, qwtEndPut);

  ctx.needFetch = true;
  ctx.taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x501));
  ctx.sinkHandle = reinterpret_cast<DataSinkHandle>(static_cast<uintptr_t>(0x601));

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwExecTask(&mgmt, 0, 0, 0, 0, 0, 0, &ctx, &queryStop, false));
  EXPECT_FALSE(queryStop);
  EXPECT_FALSE(ctx.queryExecDone);
  EXPECT_FALSE(ctx.queryRsped);
  EXPECT_EQ(QW_DEFAULT_SHORT_RUN_TIMES, qwtTestSinkBlockNum);
  EXPECT_EQ(0U, mgmt.stat.msgStat.paraSinkBackpressure);
  EXPECT_EQ(0, qwtTestParaEndCount);

  qwtTestSinkBlockNum = 0;
  qwtTestSinkMaxBlockNum = 0;
}

TEST(qwParaExecTest, blockHandoffTaskKeepsRunningToBackpressure) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  bool        queryStop = false;

  qwtTestSinkBlockNum = 0;
  qwtTestSinkMaxBlockNum = QW_DEFAULT_SHORT_RUN_TIMES + 1;
  qwtTestSinkQueryEnd = false;
  qwtTestParaEndCount = 0;
  Stub stub;
  stub.set(setTaskScalarExtraInfo, qwtSetTaskScalarExtraInfo);
  stub.set(qExecTaskOpt, qwtExecTaskOptOneBlockWithMore);
  stub.set(dsPutDataBlock, qwtPutDataBlock);
  stub.set(dsEndPut, qwtEndPut);

  ctx.needFetch = true;
  ctx.blockTransfer = true;
  ctx.taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x511));
  ctx.sinkHandle = reinterpret_cast<DataSinkHandle>(static_cast<uintptr_t>(0x611));

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwExecTask(&mgmt, 0, 0, 0, 0, 0, 0, &ctx, &queryStop, false));
  EXPECT_TRUE(queryStop);
  EXPECT_FALSE(ctx.queryExecDone);
  EXPECT_FALSE(ctx.queryRsped);
  EXPECT_EQ(QW_DEFAULT_SHORT_RUN_TIMES + 1, qwtTestSinkBlockNum);
  EXPECT_EQ(1U, mgmt.stat.msgStat.paraSinkBackpressure);
  EXPECT_EQ(0, qwtTestParaEndCount);

  qwtTestSinkBlockNum = 0;
  qwtTestSinkMaxBlockNum = 0;
}

TEST(qwParaExecTest, classicSerialTaskDoesNotShortYieldAfterResponse) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  bool        queryStop = false;

  qwtTestSinkBlockNum = 0;
  qwtTestSinkMaxBlockNum = QW_DEFAULT_SHORT_RUN_TIMES + 1;
  qwtTestSinkQueryEnd = false;
  qwtTestParaEndCount = 0;
  Stub stub;
  stub.set(setTaskScalarExtraInfo, qwtSetTaskScalarExtraInfo);
  stub.set(qExecTaskOpt, qwtExecTaskOptOneBlockWithMore);
  stub.set(dsPutDataBlock, qwtPutDataBlock);
  stub.set(dsEndPut, qwtEndPut);

  ctx.needFetch = true;
  ctx.queryRsped = true;
  ctx.taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x521));
  ctx.sinkHandle = reinterpret_cast<DataSinkHandle>(static_cast<uintptr_t>(0x621));

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwExecTask(&mgmt, 0, 0, 0, 0, 0, 0, &ctx, &queryStop, false));
  EXPECT_TRUE(queryStop);
  EXPECT_FALSE(ctx.queryExecDone);
  EXPECT_EQ(QW_DEFAULT_SHORT_RUN_TIMES + 1, qwtTestSinkBlockNum);
  EXPECT_EQ(1U, mgmt.stat.msgStat.paraSinkBackpressure);
  EXPECT_EQ(0, qwtTestParaEndCount);

  qwtTestSinkBlockNum = 0;
  qwtTestSinkMaxBlockNum = 0;
}

TEST(qwParaExecTest, signalsLocalFetchWhenParallelParaCompletes) {
  SQWorker    mgmt = {0};
  SQWTaskCtx  ctx = {0};
  SQWParaCtx  para = {0};
  SQWParaCtx* paraPtr = &para;
  int32_t     paraId = 0;
  bool        queryStop = false;

  stubSetExecTask();
  stubSetExecTaskOptFinish();

  ctx.localExec = true;
  ctx.delayFreeTask = true;
  ctx.localFetchWaiting = true;
  ctx.pLocalFetchReady = (tsem_t*)taosMemoryCalloc(1, sizeof(*ctx.pLocalFetchReady));
  ASSERT_NE(nullptr, ctx.pLocalFetchReady);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tsem_init(ctx.pLocalFetchReady, 0, 0));
  ctx.pParas = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, ctx.pParas);
  ctx.pParaOrder = taosArrayInit(1, sizeof(int32_t));
  ASSERT_NE(nullptr, ctx.pParaOrder);
  ctx.expectedParas = 1;
  ctx.activeParaId = paraId;

  para.paraId = paraId;
  para.phase = QW_PARA_RUNNING;
  para.taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x501));
  para.producer = reinterpret_cast<DataSinkProducerHandle>(static_cast<uintptr_t>(0x601));
  ctx.taskHandle = para.taskHandle;
  ctx.sinkHandle = reinterpret_cast<DataSinkHandle>(static_cast<uintptr_t>(0x701));
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(ctx.pParas, &paraId, sizeof(paraId), &paraPtr, sizeof(paraPtr)));
  ASSERT_NE(nullptr, taosArrayPush(ctx.pParaOrder, &paraId));

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwExecTask(&mgmt, 0, 0, 0, 0, 0, 0, &ctx, &queryStop, false));
  EXPECT_TRUE(queryStop);
  EXPECT_EQ(TSDB_CODE_SUCCESS, tsem_timewait(ctx.pLocalFetchReady, 1));

  ctx.taskHandle = nullptr;
  para.taskHandle = nullptr;
  para.producer = nullptr;
  taosHashCleanup(ctx.pParas);
  taosArrayDestroy(ctx.pParaOrder);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tsem_destroy(ctx.pLocalFetchReady));
  taosMemoryFree(ctx.pLocalFetchReady);
}

TEST(qwPendingShardFetchTest, keepsConnectionsIndependentByOutputShard) {
  SQWTaskCtx ctx = {};
  SQWPendingShardFetch first = {};
  first.outputShardId = 0;
  first.outputShardVersion = 7;
  first.fetchMsgType = TDMT_SCH_FETCH;
  first.connInfo.handle = reinterpret_cast<void*>(static_cast<uintptr_t>(0x111));
  SQWPendingShardFetch second = {};
  second.outputShardId = 1;
  second.outputShardVersion = 7;
  second.fetchMsgType = TDMT_SCH_FETCH;
  second.connInfo.handle = reinterpret_cast<void*>(static_cast<uintptr_t>(0x222));
  bool duplicate = false;

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwRegisterPendingShardFetch(&ctx, &first, &duplicate));
  EXPECT_FALSE(duplicate);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwRegisterPendingShardFetch(&ctx, &second, &duplicate));
  EXPECT_FALSE(duplicate);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwRegisterPendingShardFetch(&ctx, &first, &duplicate));
  EXPECT_TRUE(duplicate);

  SArray* pending = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwGetPendingShardFetches(&ctx, &pending));
  ASSERT_NE(nullptr, pending);
  ASSERT_EQ(2, taosArrayGetSize(pending));
  auto* firstSnapshot = static_cast<SQWPendingShardFetch*>(taosArrayGet(pending, 0));
  auto* secondSnapshot = static_cast<SQWPendingShardFetch*>(taosArrayGet(pending, 1));
  ASSERT_NE(nullptr, firstSnapshot);
  ASSERT_NE(nullptr, secondSnapshot);
  EXPECT_EQ(0, firstSnapshot->outputShardId);
  EXPECT_EQ(reinterpret_cast<void*>(static_cast<uintptr_t>(0x111)), firstSnapshot->connInfo.handle);
  EXPECT_EQ(1, secondSnapshot->outputShardId);
  EXPECT_EQ(reinterpret_cast<void*>(static_cast<uintptr_t>(0x222)), secondSnapshot->connInfo.handle);
  taosArrayDestroy(pending);

  SQWPendingShardFetch removed = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwRemovePendingShardFetch(&ctx, 0, 0, 7, &removed));
  EXPECT_EQ(reinterpret_cast<void*>(static_cast<uintptr_t>(0x111)), removed.connInfo.handle);
  pending = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwGetPendingShardFetches(&ctx, &pending));
  ASSERT_NE(nullptr, pending);
  ASSERT_EQ(1, taosArrayGetSize(pending));
  secondSnapshot = static_cast<SQWPendingShardFetch*>(taosArrayGet(pending, 0));
  ASSERT_NE(nullptr, secondSnapshot);
  EXPECT_EQ(1, secondSnapshot->outputShardId);
  taosArrayDestroy(pending);

  taosArrayDestroy(ctx.pPendingShardFetches);
  ctx.pPendingShardFetches = nullptr;
}

TEST(qwPendingShardFetchTest, rejectsShardFetchForRegularTask) {
  SQWorker   mgmt = {};
  uint64_t   sId = 1;
  uint64_t   qId = 2;
  uint64_t   cId = 3;
  uint64_t   tId = 4;
  int64_t    rId = 0;
  int32_t    eId = 5;
  void*      rsp = nullptr;
  SQWTaskCtx* ctx = nullptr;

  mgmt.ctxHash = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, mgmt.ctxHash);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwAddTaskCtx(&mgmt, sId, qId, cId, tId, rId, eId));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwGetTaskCtx(&mgmt, sId, qId, cId, tId, rId, eId, &ctx));
  ASSERT_NE(nullptr, ctx);
  ctx->queryRsped = true;

  EXPECT_EQ(TSDB_CODE_QRY_INVALID_INPUT,
            qWorkerProcessLocalFetch(&mgmt, sId, qId, cId, tId, rId, eId, 1, 1, 0, &rsp, nullptr));
  EXPECT_EQ(nullptr, rsp);
  EXPECT_EQ(nullptr, ctx->pPendingShardFetches);

  taosHashCleanup(mgmt.ctxHash);
}

TEST(qwFetchOwnershipTest, requestCleanupDoesNotFreeTransferredOperatorParam) {
  static SOperatorParam* transferredParam = nullptr;
  static bool requestRetainedParam = false;
  SOperatorParam param = {};
  SQWorker mgmt = {};
  SMsgHead header = {};
  SRpcMsg rpc = {};
  rpc.pCont = &header;
  rpc.contLen = sizeof(header);
  rpc.msgType = TDMT_SCH_FETCH;
  transferredParam = &param;
  requestRetainedParam = false;

  auto decode = +[](void* data, int32_t size, SResFetchReq* req) -> int32_t {
    req->pOpParam = transferredParam;
    return TSDB_CODE_SUCCESS;
  };
  auto process = +[](QW_FPARAMS_DEF, SQWMsg* msg) -> int32_t {
    EXPECT_EQ(transferredParam, msg->msg);
    EXPECT_EQ(nullptr, reinterpret_cast<SResFetchReq*>(msg->req)->pOpParam);
    msg->msg = nullptr;
    return TSDB_CODE_SUCCESS;
  };
  auto destroy = +[](SResFetchReq* req) {
    requestRetainedParam = req->pOpParam != nullptr;
  };
  Stub stub;
  stub.set(tDeserializeSResFetchReq, decode);
  stub.set(qwProcessFetch, process);
  stub.set(tDestroySResFetchReq, destroy);

  EXPECT_EQ(TSDB_CODE_SUCCESS, qWorkerProcessFetchMsg(&mgmt, &mgmt, &rpc, 0));
  EXPECT_FALSE(requestRetainedParam);
  transferredParam = nullptr;
}

TEST(qwFetchOwnershipTest, twoPassRescanSavesFetchConnectionBeforeQueueing) {
  static SQWTaskCtx* activeCtx = nullptr;
  SQWorker mgmt = {};
  SQWTaskCtx ctx = {};
  SQWMsg msg = {};
  SOperatorParam param = {};
  bool rspSent = false;
  ctx.taskHandle = &ctx;
  ctx.sinkHandle = &ctx;
  ctx.queryEnd = true;
  ctx.noQuickFree = true;
  ctx.phase2RescanPending = true;
  msg.msg = &param;
  msg.msgType = TDMT_SCH_FETCH;
  msg.connInfo.handle = &msg;
  activeCtx = &ctx;

  auto reset = +[](DataSinkHandle handle) {};
  auto update = +[](qTaskInfo_t task, void* param) {};
  auto queue = +[](QW_FPARAMS_DEF, SRpcHandleInfo* conn, int32_t taskType) -> int32_t {
    EXPECT_EQ(conn->handle, activeCtx->dataConnInfo.handle);
    EXPECT_EQ(TDMT_SCH_FETCH, activeCtx->fetchMsgType);
    EXPECT_TRUE(QW_EVENT_RECEIVED(activeCtx, QW_EVENT_FETCH));
    QW_SET_EVENT_PROCESSED(activeCtx, QW_EVENT_FETCH);
    return TSDB_CODE_SUCCESS;
  };
  Stub stub;
  stub.set(dsReset, reset);
  stub.set(qUpdateOperatorParam, update);
  stub.set(qwBuildAndSendCQueryMsg, queue);

  EXPECT_EQ(TSDB_CODE_SUCCESS, qwStartTwoPassRescanExec(&mgmt, 1, 2, 3, 4, 0, 0, &ctx, &msg, &rspSent));
  EXPECT_FALSE(rspSent);
  EXPECT_TRUE(QW_EVENT_PROCESSED(&ctx, QW_EVENT_FETCH));
  EXPECT_FALSE(ctx.noQuickFree);
  EXPECT_FALSE(ctx.phase2RescanPending);
  activeCtx = nullptr;
}

TEST(qwPendingShardFetchTest, rejectsRemoteShardFetchForRegularTask) {
  SQWorker     mgmt = {};
  uint64_t     sId = 1;
  uint64_t     qId = 2;
  uint64_t     cId = 3;
  uint64_t     tId = 4;
  int64_t      rId = 0;
  int32_t      eId = 5;
  SQWTaskCtx*  ctx = nullptr;
  SResFetchReq req = {};
  req.outputShardId = 1;
  req.outputShardVersion = 1;
  SQWMsg msg = {};
  msg.msgType = TDMT_SCH_FETCH;
  msg.req = &req;
  msg.connInfo.handle = reinterpret_cast<void*>(static_cast<uintptr_t>(0x123));

  qwtCapturedFetchRspCount = 0;
  stubSetCaptureFetchResponse();
  mgmt.ctxHash = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, mgmt.ctxHash);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwAddTaskCtx(&mgmt, sId, qId, cId, tId, rId, eId));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwGetTaskCtx(&mgmt, sId, qId, cId, tId, rId, eId, &ctx));
  ASSERT_NE(nullptr, ctx);
  ctx->queryRsped = true;

  EXPECT_EQ(TSDB_CODE_SUCCESS, qwProcessFetch(&mgmt, sId, qId, cId, tId, rId, eId, &msg));
  ASSERT_EQ(1, qwtCapturedFetchRspCount);
  EXPECT_EQ(TSDB_CODE_QRY_INVALID_INPUT, qwtCapturedFetchRspCode[0]);
  EXPECT_EQ(msg.connInfo.handle, qwtCapturedFetchRspHandle[0]);
  EXPECT_EQ(nullptr, ctx->pPendingShardFetches);

  taosHashCleanup(mgmt.ctxHash);
}

TEST(qwPendingShardFetchTest, allowsShardFetchForParallelTasks) {
  SQWTaskCtx regular = {};
  SQWTaskCtx parallel = {};

  parallel.paraDesc.enabled = true;

  // A sink that publishes output shards is always planned as a parallel output, so the plan's
  // parallel contract is the only thing this question turns on.
  EXPECT_FALSE(qwTaskSupportsShardFetch(&regular));
  EXPECT_TRUE(qwTaskSupportsShardFetch(&parallel));
}

TEST(qwPendingShardFetchTest, dropRepliesCancelledToEveryPendingShardFetch) {
  SQWorker   mgmt = {};
  SQWTaskCtx ctx = {};
  uint64_t   sId = 1;
  uint64_t   qId = 2;
  uint64_t   cId = 3;
  uint64_t   tId = 4;
  int64_t    rId = 0;
  int32_t    eId = 5;
  char       id[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {};

  qwtCapturedFetchRspCount = 0;
  stubSetCaptureFetchResponse();
  mgmt.ctxHash = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, mgmt.ctxHash);
  ctx.pPendingShardFetches = taosArrayInit(2, sizeof(SQWPendingShardFetch));
  ASSERT_NE(nullptr, ctx.pPendingShardFetches);

  SQWPendingShardFetch first = {};
  first.outputShardId = 0;
  first.outputShardVersion = 1;
  first.fetchMsgType = TDMT_SCH_FETCH;
  first.connInfo.handle = reinterpret_cast<void*>(static_cast<uintptr_t>(0x111));
  SQWPendingShardFetch second = {};
  second.outputShardId = 1;
  second.outputShardVersion = 1;
  second.fetchMsgType = TDMT_SCH_FETCH;
  second.connInfo.handle = reinterpret_cast<void*>(static_cast<uintptr_t>(0x222));
  ASSERT_NE(nullptr, taosArrayPush(ctx.pPendingShardFetches, &first));
  ASSERT_NE(nullptr, taosArrayPush(ctx.pPendingShardFetches, &second));
  QW_SET_QTID(id, qId, cId, tId, eId);
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(mgmt.ctxHash, id, sizeof(id), &ctx, sizeof(ctx)));

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwDropTaskCtx(&mgmt, sId, qId, cId, tId, rId, eId));
  EXPECT_EQ(2, qwtCapturedFetchRspCount);
  EXPECT_EQ(TSDB_CODE_TSC_QUERY_CANCELLED, qwtCapturedFetchRspCode[0]);
  EXPECT_EQ(TSDB_CODE_TSC_QUERY_CANCELLED, qwtCapturedFetchRspCode[1]);
  EXPECT_EQ(reinterpret_cast<void*>(static_cast<uintptr_t>(0x111)), qwtCapturedFetchRspHandle[0]);
  EXPECT_EQ(reinterpret_cast<void*>(static_cast<uintptr_t>(0x222)), qwtCapturedFetchRspHandle[1]);
  EXPECT_EQ(0, taosHashGetSize(mgmt.ctxHash));
  taosHashCleanup(mgmt.ctxHash);
}

TEST(qwTaskLifecycleTest, dropDefersContextCleanupUntilCqueryHandlersExit) {
  SQWorker   mgmt = {};
  SQWTaskCtx ctx = {};
  uint64_t   sId = 1;
  uint64_t   qId = 2;
  uint64_t   cId = 3;
  uint64_t   tId = 4;
  int64_t    rId = 0;
  int32_t    eId = 5;
  char       id[sizeof(qId) + sizeof(cId) + sizeof(tId) + sizeof(eId)] = {};

  mgmt.ctxHash = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_BINARY), false, HASH_ENTRY_LOCK);
  ASSERT_NE(nullptr, mgmt.ctxHash);
  ctx.paraDesc.enabled = true;
  atomic_store_32(&ctx.refCount, 1);
  QW_SET_QTID(id, qId, cId, tId, eId);
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(mgmt.ctxHash, id, sizeof(id), &ctx, sizeof(ctx)));

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwDropTaskCtx(&mgmt, sId, qId, cId, tId, rId, eId));
  EXPECT_EQ(1, taosHashGetSize(mgmt.ctxHash));

  SQWTaskCtx* storedCtx = (SQWTaskCtx*)taosHashGet(mgmt.ctxHash, id, sizeof(id));
  ASSERT_NE(nullptr, storedCtx);
  atomic_store_32(&storedCtx->refCount, 0);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwDropTaskCtx(&mgmt, sId, qId, cId, tId, rId, eId));
  EXPECT_EQ(0, taosHashGetSize(mgmt.ctxHash));
  taosHashCleanup(mgmt.ctxHash);
}

TEST(qwParaExecTest, exportsParallelExecutionCounters) {
  SQWorker     mgmt = {0};
  SReadHandle  handle = {0};
  SMsgCb       msgCb = {0};
  SQWorkerStat stat = {0};

  msgCb.qsizeFp = qwtGetQueueSize;
  handle.pMsgCb = &msgCb;
  mgmt.stat.msgStat.paraFirstOutputReady = 3;
  mgmt.stat.msgStat.paraCqueryWakeups = 5;
  mgmt.stat.msgStat.paraSinkBackpressure = 7;

  ASSERT_EQ(TSDB_CODE_SUCCESS, qWorkerGetStat(&handle, &mgmt, &stat));
  EXPECT_EQ(3U, stat.paraFirstOutputReady);
  EXPECT_EQ(5U, stat.paraCqueryWakeups);
  EXPECT_EQ(7U, stat.paraSinkBackpressure);
}

TEST(qwParaExecTest, queuesGenerationCheckedParaMessage) {
  SQWorker mgmt = {0};
  mgmt.nodeId = 17;
  mgmt.msgCb.putToQueueFp = (PutToQueueFp)qwtCaptureParaQueue;

  qwtResetCapturedParaMsgs();
  SRpcHandleInfo conn = {};
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwBuildAndSendParaCQueryMsg(&mgmt, 11, 22, 33, 44, 0, 55, &conn, TASK_TYPE_QUERY, 3, 7));
  ASSERT_EQ(1, qwtCapturedParaQueueCount);
  ASSERT_NE(nullptr, qwtCapturedParaMsg.pCont);

  auto* req = static_cast<SQueryContinueReq*>(qwtCapturedParaMsg.pCont);
  EXPECT_EQ(11U, req->sId);
  EXPECT_EQ(22U, req->queryId);
  EXPECT_EQ(33U, req->clientId);
  EXPECT_EQ(44U, req->taskId);
  EXPECT_EQ(55, req->execId);
  EXPECT_EQ(3, req->paraId);
  EXPECT_EQ(7U, req->paraGeneration);

  qwtResetCapturedParaMsgs();
}

TEST(qwParaExecTest, allocatesMonotonicGenerationForDynamicPara) {
  SQWTaskCtx ctx = {};
  ctx.generation = 1;
  ctx.nextParaGeneration = 1;

  EXPECT_EQ(2U, qwAllocateParaGeneration(&ctx));
  EXPECT_EQ(3U, qwAllocateParaGeneration(&ctx));

  ctx.nextParaGeneration = UINT64_MAX;
  EXPECT_EQ(0U, qwAllocateParaGeneration(&ctx));
}

TEST(qwParaExecTest, stagesInitialMessagesBeforeActivationAndPublishesEveryPara) {
  SQWorker    mgmt = {};
  SQWTaskCtx  ctx = {};
  SQWParaCtx  paras[2] = {};
  SRpcHandleInfo conn = {};

  mgmt.nodeId = 17;
  mgmt.msgCb.putToQueueFp = (PutToQueueFp)qwtCaptureParaQueue;
  qwtResetCapturedParaMsgs();
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwtInitStagedParaCtx(&ctx, paras, 2));

  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwPrepareInitialParaQueries(&mgmt, 11, 22, 33, 44, 0, 55, &ctx, &conn));
  ASSERT_EQ(QW_TASK_ACTIVATING, ctx.activation);
  ASSERT_EQ(0, qwtCapturedParaQueueCount);
  ASSERT_NE(nullptr, ctx.pStagedParaMsgs);
  ASSERT_EQ(2, taosArrayGetSize(ctx.pStagedParaMsgs));
  for (int32_t i = 0; i < 2; ++i) {
    EXPECT_EQ(QW_PARA_QUEUED, paras[i].phase);
    EXPECT_TRUE(paras[i].queryInQueue);
    EXPECT_EQ(1, paras[i].messageRefs);
  }

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwPublishInitialParaQueries(&mgmt, 11, 22, 33, 44, 0, 55, &ctx));
  EXPECT_EQ(QW_TASK_ACTIVE, ctx.activation);
  EXPECT_EQ(nullptr, ctx.pStagedParaMsgs);
  ASSERT_EQ(2, qwtCapturedParaQueueCount);
  for (int32_t i = 0; i < 2; ++i) {
    auto *req = static_cast<SQueryContinueReq *>(qwtCapturedParaMsgs[i].pCont);
    ASSERT_NE(nullptr, req);
    EXPECT_EQ(i, req->paraId);
    EXPECT_EQ((uint64_t)(i + 1), req->paraGeneration);
  }

  qwtResetCapturedParaMsgs();
  qwtDestroyStagedParaCtx(&ctx);
}

TEST(qwParaExecTest, rollsBackStagedMessagesWhenParaIsMissing) {
  SQWorker    mgmt = {};
  SQWTaskCtx  ctx = {};
  SQWParaCtx  paras[2] = {};
  SRpcHandleInfo conn = {};
  int32_t secondParaId = 1;

  mgmt.nodeId = 17;
  mgmt.msgCb.putToQueueFp = (PutToQueueFp)qwtCaptureParaQueue;
  qwtResetCapturedParaMsgs();
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwtInitStagedParaCtx(&ctx, paras, 2));
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashRemove(ctx.pParas, &secondParaId, sizeof(secondParaId)));

  ASSERT_EQ(TSDB_CODE_QRY_TASK_CTX_NOT_EXIST,
            qwPrepareInitialParaQueries(&mgmt, 11, 22, 33, 44, 0, 55, &ctx, &conn));
  EXPECT_EQ(nullptr, ctx.pStagedParaMsgs);
  EXPECT_EQ(0, qwtCapturedParaQueueCount);
  EXPECT_EQ(QW_PARA_NEW, paras[0].phase);
  EXPECT_FALSE(paras[0].queryInQueue);
  EXPECT_EQ(0, paras[0].messageRefs);

  qwtDestroyStagedParaCtx(&ctx);
}

TEST(qwParaExecTest, retiresTaskWhenStagedPublishFails) {
  SQWorker    mgmt = {};
  SQWTaskCtx  ctx = {};
  SQWParaCtx  paras[2] = {};
  SRpcHandleInfo conn = {};

  mgmt.nodeId = 17;
  mgmt.msgCb.putToQueueFp = (PutToQueueFp)qwtCaptureParaQueue;
  qwtResetCapturedParaMsgs();
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwtInitStagedParaCtx(&ctx, paras, 2));
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            qwPrepareInitialParaQueries(&mgmt, 11, 22, 33, 44, 0, 55, &ctx, &conn));
  qwtCaptureParaQueueFailAt = 1;

  ASSERT_EQ(TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR,
            qwPublishInitialParaQueries(&mgmt, 11, 22, 33, 44, 0, 55, &ctx));
  EXPECT_EQ(QW_TASK_RETIRING, ctx.activation);
  EXPECT_EQ(nullptr, ctx.pStagedParaMsgs);
  EXPECT_EQ(1, qwtCapturedParaQueueCount);
  for (int32_t i = 0; i < 2; ++i) {
    EXPECT_EQ(QW_PARA_DROPPED, paras[i].phase);
    EXPECT_FALSE(paras[i].queryInQueue);
  }
  EXPECT_EQ(1, paras[0].messageRefs);
  EXPECT_EQ(0, paras[1].messageRefs);

  qwtResetCapturedParaMsgs();
  qwtDestroyStagedParaCtx(&ctx);
}

TEST(qwParaExecTest, discardsQueuedRetiredParaMessageWithoutExecutingIt) {
  SQWParaCtx para = {};
  para.paraId = 7;
  para.generation = 3;
  para.retired = true;
  para.phase = QW_PARA_QUEUED;
  para.queryInQueue = true;
  para.queryContinue = true;
  para.messageRefs = 1;

  QW_LOCK(QW_WRITE, &para.lock);
  qwDiscardRetiredParaCQueryLocked(&para);
  QW_UNLOCK(QW_WRITE, &para.lock);

  EXPECT_EQ(QW_PARA_DROPPED, para.phase);
  EXPECT_FALSE(para.queryInQueue);
  EXPECT_FALSE(para.queryContinue);
  EXPECT_EQ(0, para.messageRefs);

  QW_LOCK(QW_WRITE, &para.lock);
  qwDiscardRetiredParaCQueryLocked(&para);
  QW_UNLOCK(QW_WRITE, &para.lock);
  EXPECT_EQ(0, para.messageRefs);
}

TEST(qwParaSetUpdateTest, rejectsAdjustWhileQueryResponseIsSending) {
  SQWorker   mgmt = {};
  SQWTaskCtx ctx = {};
  ctx.paraDesc.allowAdjust = true;
  ctx.activation = QW_TASK_ACTIVE;
  ctx.rspState = QW_RSP_SENDING;
  ctx.pParas = taosHashInit(1, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ctx.pParaOrder = taosArrayInit(1, sizeof(int32_t));
  ctx.sinkHandle = reinterpret_cast<void*>(static_cast<uintptr_t>(1));
  ASSERT_NE(nullptr, ctx.pParas);
  ASSERT_NE(nullptr, ctx.pParaOrder);

  SArray* inputs = taosArrayInit(1, sizeof(SQueryParaReq));
  ASSERT_NE(nullptr, inputs);
  SQueryParaReq input = {};
  ASSERT_NE(nullptr, taosArrayPush(inputs, &input));
  EXPECT_EQ(TSDB_CODE_ACTION_IN_PROGRESS,
            qwAdjustUnstartedParas(&mgmt, 1, 2, 3, 4, 0, 5, &ctx, inputs));

  taosArrayDestroy(inputs);
  taosHashCleanup(ctx.pParas);
  taosArrayDestroy(ctx.pParaOrder);
}

TEST(qwParaPreprocessSnapshotTest, validatesCatalogListTaskAndNodeView) {
  SQWorker       mgmt = {};
  SQWTaskCtx     ctx = {};
  STableListInfo* legacy = tableListCreate();
  ASSERT_NE(nullptr, legacy);
  ASSERT_EQ(TSDB_CODE_SUCCESS, tableListAddTableInfo(legacy, 901, 31));
  ASSERT_EQ(TSDB_CODE_SUCCESS, qCreateQueryTableListFromLegacy(legacy,
                                                                 reinterpret_cast<SQueryTableList**>(&ctx.pParaTableList)));
  ASSERT_NE(nullptr, ctx.pParaTableList);

  mgmt.nodeId = 17;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwAcquirePreprocessSnapshot(&mgmt, &ctx, ctx.pParaTableList));
  EXPECT_EQ(1U, ctx.snapshot.taskGeneration);
  EXPECT_EQ(17, ctx.snapshot.nodeId);
  EXPECT_EQ(TSDB_CODE_SUCCESS, qwValidatePreprocessSnapshot(&mgmt, &ctx));

  ++ctx.generation;
  EXPECT_EQ(TSDB_CODE_CTG_VG_META_MISMATCH, qwValidatePreprocessSnapshot(&mgmt, &ctx));
  --ctx.generation;
  ++ctx.snapshot.tableListVersion;
  EXPECT_EQ(TSDB_CODE_CTG_VG_META_MISMATCH, qwValidatePreprocessSnapshot(&mgmt, &ctx));
  --ctx.snapshot.tableListVersion;
  ++ctx.snapshot.catalogEpoch;
  EXPECT_EQ(TSDB_CODE_CTG_VG_META_MISMATCH, qwValidatePreprocessSnapshot(&mgmt, &ctx));
  --ctx.snapshot.catalogEpoch;
  ++mgmt.nodeId;
  EXPECT_EQ(TSDB_CODE_CTG_VG_META_MISMATCH, qwValidatePreprocessSnapshot(&mgmt, &ctx));

  qReleaseParaTableListSnapshot(ctx.pParaTableList);
  ctx.pParaTableList = nullptr;
  tableListDestroy(legacy);
}

TEST(qwExplainParaSetTest, acceptsOnlyNextVersionAndFreezesTerminalSnapshot) {
  SQWTaskCtx ctx = {};
  ctx.explain = true;

  SArray *firstSet = taosArrayInit(2, sizeof(SQWExplainParaIdentity));
  ASSERT_NE(nullptr, firstSet);
  SQWExplainParaIdentity first = {};
  first.paraId = 0;
  first.generation = 1;
  SQWExplainParaIdentity second = {};
  second.paraId = 1;
  second.generation = 1;
  ASSERT_NE(nullptr, taosArrayPush(firstSet, &first));
  ASSERT_NE(nullptr, taosArrayPush(firstSet, &second));
  SQWExplainParaSetUpdate firstUpdate = {};
  firstUpdate.version = 1;
  firstUpdate.pIdentities = firstSet;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwApplyExplainParaSetUpdate(&ctx, &firstUpdate));
  EXPECT_EQ(1U, ctx.paraSetVersion);
  EXPECT_EQ(0U, ctx.explainCompletionVersion);
  EXPECT_EQ(nullptr, ctx.pExplainCompletionSet);

  EXPECT_EQ(TSDB_CODE_SUCCESS, qwApplyExplainParaSetUpdate(&ctx, &firstUpdate));
  SQWExplainParaSetUpdate skippedUpdate = {};
  skippedUpdate.version = 3;
  skippedUpdate.pIdentities = firstSet;
  EXPECT_EQ(TSDB_CODE_QRY_TASK_STATUS_ERROR, qwApplyExplainParaSetUpdate(&ctx, &skippedUpdate));
  EXPECT_EQ(1U, ctx.paraSetVersion);

  SArray *secondSet = taosArrayInit(2, sizeof(SQWExplainParaIdentity));
  ASSERT_NE(nullptr, secondSet);
  SQWExplainParaIdentity replacement = {};
  replacement.paraId = 2;
  replacement.generation = 2;
  ASSERT_NE(nullptr, taosArrayPush(secondSet, &second));
  ASSERT_NE(nullptr, taosArrayPush(secondSet, &replacement));
  SQWExplainParaSetUpdate secondUpdate = {};
  secondUpdate.version = 2;
  secondUpdate.pIdentities = secondSet;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwApplyExplainParaSetUpdate(&ctx, &secondUpdate));
  EXPECT_EQ(2U, ctx.paraSetVersion);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwRetireExplainPara(&ctx, 1, 1));
  EXPECT_EQ(0U, ctx.explainCompletionVersion);
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwRetireExplainPara(&ctx, 2, 2));
  EXPECT_EQ(2U, ctx.explainCompletionVersion);
  ASSERT_NE(nullptr, ctx.pExplainCompletionSet);
  EXPECT_EQ(2, taosArrayGetSize(ctx.pExplainCompletionSet));

  EXPECT_EQ(TSDB_CODE_SUCCESS, qwApplyExplainParaSetUpdate(&ctx, &firstUpdate));
  EXPECT_EQ(2U, ctx.paraSetVersion);

  taosArrayDestroy(firstSet);
  taosArrayDestroy(secondSet);
  taosArrayDestroy(ctx.pExplainParaSet);
  taosArrayDestroy(ctx.pExplainCompletionSet);
}

TEST(qwExplainParaExecTest, collectsAndSortsEveryParallelExecutorResponse) {
  SQWorker   mgmt = {};
  SQWTaskCtx ctx = {};
  SQWParaCtx first = {};
  SQWParaCtx second = {};
  SQWParaCtx* firstPtr = &first;
  SQWParaCtx* secondPtr = &second;
  int32_t firstId = 0;
  int32_t secondId = 1;

  stubSetExplainExecInfo();
  ctx.localExec = true;
  ctx.taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x200));
  ctx.explainRes = taosArrayInit(1, sizeof(SExplainLocalRsp));
  ctx.pParas = taosHashInit(2, taosGetDefaultHashFunction(TSDB_DATA_TYPE_INT), false, HASH_ENTRY_LOCK);
  ctx.pParaOrder = taosArrayInit(2, sizeof(int32_t));
  ASSERT_NE(nullptr, ctx.explainRes);
  ASSERT_NE(nullptr, ctx.pParas);
  ASSERT_NE(nullptr, ctx.pParaOrder);

  first.paraId = firstId;
  first.generation = 3;
  first.taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x201));
  second.paraId = secondId;
  second.generation = 4;
  second.taskHandle = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x202));
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(ctx.pParas, &secondId, sizeof(secondId), &secondPtr, sizeof(secondPtr)));
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosHashPut(ctx.pParas, &firstId, sizeof(firstId), &firstPtr, sizeof(firstPtr)));
  ASSERT_NE(nullptr, taosArrayPush(ctx.pParaOrder, &secondId));
  ASSERT_NE(nullptr, taosArrayPush(ctx.pParaOrder, &firstId));

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwSendExplainResponse(&mgmt, 11, 12, 13, 14, 15, 16, &ctx));
  ASSERT_TRUE(ctx.explainRsped);
  ASSERT_EQ(1, taosArrayGetSize(ctx.explainRes));
  auto* response = static_cast<SExplainLocalRsp*>(taosArrayGet(ctx.explainRes, 0));
  ASSERT_NE(nullptr, response);
  EXPECT_EQ(13U, response->cId);
  EXPECT_EQ(14U, response->tId);
  ASSERT_EQ(1, response->rsp.numOfPlans);
  ASSERT_EQ(sizeof(uint64_t), response->rsp.subplanInfo[0].verboseLen);
  ASSERT_NE(nullptr, response->rsp.subplanInfo[0].verboseInfo);
  EXPECT_NE((void*)&kQwtBorrowedExplainInfo, response->rsp.subplanInfo[0].verboseInfo);
  ASSERT_EQ(2, response->rsp.numOfParaExecInfo);
  ASSERT_NE(nullptr, response->rsp.paraExecInfo);
  EXPECT_EQ(100U, response->rsp.paraExecInfo[0].taskId);
  EXPECT_EQ(0, response->rsp.paraExecInfo[0].paraId);
  EXPECT_EQ(3U, response->rsp.paraExecInfo[0].paraGeneration);
  EXPECT_EQ(200U, response->rsp.paraExecInfo[1].taskId);
  EXPECT_EQ(1, response->rsp.paraExecInfo[1].paraId);
  EXPECT_EQ(4U, response->rsp.paraExecInfo[1].paraGeneration);

  tFreeSExplainRsp(&response->rsp);
  taosArrayDestroy(ctx.explainRes);
  taosHashCleanup(ctx.pParas);
  taosArrayDestroy(ctx.pParaOrder);
}

TEST(qwParaExecTest, buildsMutuallyExclusiveHalfOpenTimeRangeShards) {
  SParaTimeRange range = {};
  range.begin = -5;
  range.endExclusive = 6;
  SArray* shards = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwBuildTimeRangeShards(&range, 3, &shards));
  ASSERT_NE(nullptr, shards);
  ASSERT_EQ(3, taosArrayGetSize(shards));

  TSKEY expectedBegin = range.begin;
  for (int32_t i = 0; i < 3; ++i) {
    const auto* shard = static_cast<const SQueryParaReq*>(taosArrayGet(shards, i));
    ASSERT_NE(nullptr, shard);
    EXPECT_EQ(PARA_EXEC_TIME_RANGE, shard->range.type);
    EXPECT_EQ(0U, shard->range.tableListVersion);
    EXPECT_EQ(expectedBegin, shard->range.range.timeRange.begin);
    EXPECT_LT(shard->range.range.timeRange.begin, shard->range.range.timeRange.endExclusive);
    EXPECT_EQ(TSDB_CODE_SUCCESS, tValidateQueryParaReqChecksum(shard));
    expectedBegin = shard->range.range.timeRange.endExclusive;
  }
  EXPECT_EQ(6, expectedBegin);
  taosArrayDestroy(shards);

  range.endExclusive = range.begin;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, qwBuildTimeRangeShards(&range, 2, &shards));
  range.begin = 0;
  range.endExclusive = 2;
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, qwBuildTimeRangeShards(&range, 3, &shards));
}

TEST(qwParaExecTest, buildsDisjointBlockHashShardsCoveringFullSpace) {
  SArray* shards = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwBuildBlockHashShards(4, 7, &shards));
  ASSERT_NE(nullptr, shards);
  ASSERT_EQ(4, taosArrayGetSize(shards));

  uint64_t expectedBegin = 0;
  for (int32_t i = 0; i < 4; ++i) {
    const auto* shard = static_cast<const SQueryParaReq*>(taosArrayGet(shards, i));
    ASSERT_NE(nullptr, shard);
    EXPECT_EQ(PARA_EXEC_BLOCK_RANGE, shard->range.type);
    EXPECT_EQ(7U, shard->range.tableListVersion);
    EXPECT_EQ(expectedBegin, shard->range.range.blockRange.begin);
    EXPECT_LE(shard->range.range.blockRange.begin, shard->range.range.blockRange.end);
    EXPECT_EQ(TSDB_CODE_SUCCESS, tValidateQueryParaReqChecksum(shard));
    if (i + 1 == 4) {
      EXPECT_EQ(UINT64_MAX, shard->range.range.blockRange.end);
    } else {
      expectedBegin = shard->range.range.blockRange.end + 1;
    }
  }
  taosArrayDestroy(shards);

  EXPECT_EQ(TSDB_CODE_INVALID_PARA, qwBuildBlockHashShards(0, 7, &shards));
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, qwBuildBlockHashShards(2, 0, &shards));
}

TEST(qwParaAdmissionTest, perTaskLimitIsHalfTheQueryWorkerThreads) {
  SQWorker mgmt = {0};
  mgmt.nodeType = NODE_TYPE_VNODE;
  ASSERT_EQ(TSDB_CODE_SUCCESS, taosThreadMutexInit(&mgmt.paraAdmissionLock, NULL));

  int32_t savedThreads = tsNumOfVnodeQueryThreads;
  tsNumOfVnodeQueryThreads = 8;

  int32_t granted = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwReserveParaAdmission(&mgmt, 0x1234, 8, false, &granted));
  EXPECT_EQ(4, granted);

  // An over-limit hint (8 > 4) is invalid rather than an error: the node cap wins.
  int32_t forced = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwReserveParaAdmission(&mgmt, 0x1235, 8, true, &forced));
  EXPECT_EQ(4, forced);

  ASSERT_EQ(TSDB_CODE_SUCCESS, qwReserveParaAdmission(&mgmt, 0x1236, 4, true, &forced));
  EXPECT_EQ(4, forced);

  granted = 0;
  ASSERT_EQ(TSDB_CODE_SUCCESS, qwReserveParaAdmission(&mgmt, 0x1237, 8, false, &granted));
  EXPECT_EQ(4, granted);

  qwReleaseParaAdmission(&mgmt, 0x1234, 4);
  qwReleaseParaAdmission(&mgmt, 0x1235, 4);
  qwReleaseParaAdmission(&mgmt, 0x1236, 4);
  qwReleaseParaAdmission(&mgmt, 0x1237, 4);
  EXPECT_EQ(0, mgmt.activeParaLeases);

  tsNumOfVnodeQueryThreads = savedThreads;
  taosHashCleanup(mgmt.paraQueryLeases);
  taosThreadMutexDestroy(&mgmt.paraAdmissionLock);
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
  // Whether the block came in with a producer identity (a handed-over executor block) or was
  // materialized by the pre-reducer, in which case the sink is its only holder.
  std::vector<bool> hasOrigin;
  bool fail = false;
  int pauseAt = 0;
};

int32_t putLocalSubqueryBlock(DataSinkHandle handle, const SInputData* input, bool* more) {
  auto* sink = reinterpret_cast<LocalSubquerySink*>(handle);
  if (sink->fail) return TSDB_CODE_OUT_OF_MEMORY;
  auto* block = (SSDataBlock*)input->pData;
  sink->rows.push_back(block->info.rows);
  sink->hasOrigin.push_back(input->pOrigin != NULL);
  *more = static_cast<int>(sink->rows.size()) != sink->pauseAt;
  // The merged put hands the block over: on success the sink owns it and, in this fake, releases it
  // here. A handed-over block normally goes back to its producer by id; with no live task the only
  // release path left is to destroy it.
  blockDataDestroy(block);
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
        EXPECT_EQ(std::vector<bool>{false}, sink.hasOrigin);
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
  EXPECT_EQ((std::vector<bool>{false, true}), sink.hasOrigin);
  EXPECT_FALSE(more);
  EXPECT_FALSE(task.subQEarlyStop);
  flush(0);
}

TEST_F(SubqueryPreprocessTest, localMaterializedBlockAndDirectPutFailure) {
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
    EXPECT_EQ(std::vector<bool>{false}, sink.hasOrigin);
  }
  // With the reducer gone the input goes straight to the sink; a refused put must give the
  // handed-over block back to its producer instead of freeing it here.
  task.pSubQPreproc = nullptr;
  sink.fail = true;
  static int returned;
  returned = 0;
  {
    Stub stub;
    stub.set(dsPutDataBlock, putLocalSubqueryBlock);
    stub.set(qReturnHandoffBlock, +[](qTaskInfo_t, SSDataBlock*) { ++returned; });
    EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, qwProcessLocalBlock(&task, in, true, &more));
    EXPECT_FALSE(more);
  }
  EXPECT_EQ(1, returned);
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

TEST(qwDbgValidateStatusTest, transitionMatrixAndDuplicateSuccIdempotence) {
  SQWorker mgmt = {};
  bool     savedStatusEnable = gQWDebug.statusEnable;
  gQWDebug.statusEnable = true;
  gQWDebug.lockEnable = false;
  gQWDebug.dumpEnable = false;

  auto validate = [&](int8_t from, int8_t to, bool dynamicTask, bool* ignore) {
    *ignore = false;
    return qwDbgValidateStatus(&mgmt, 1, 2, 3, 4, 5, 6, from, to, ignore, dynamicTask);
  };

  // Concurrent fetch handlers draining the same ended task may each report SUCC. The duplicate
  // report must be ignored instead of surfacing APP_ERROR (the historical end-of-stream failure).
  for (bool dynamicTask : {false, true}) {
    bool ignore = false;
    EXPECT_EQ(TSDB_CODE_SUCCESS, validate(JOB_TASK_STATUS_SUCC, JOB_TASK_STATUS_SUCC, dynamicTask, &ignore));
    EXPECT_TRUE(ignore);
  }
  // Duplicate EXEC and FAIL reports are idempotent too.
  for (int8_t status : {JOB_TASK_STATUS_EXEC, JOB_TASK_STATUS_FAIL}) {
    bool ignore = false;
    EXPECT_EQ(TSDB_CODE_SUCCESS, validate(status, status, false, &ignore));
    EXPECT_TRUE(ignore);
  }
  // Other same-status transitions remain errors for ordinary tasks.
  for (int8_t status : {JOB_TASK_STATUS_NULL, JOB_TASK_STATUS_INIT, JOB_TASK_STATUS_PART_SUCC,
                        JOB_TASK_STATUS_DROP}) {
    bool ignore = false;
    EXPECT_EQ(TSDB_CODE_APP_ERROR, validate(status, status, false, &ignore));
    EXPECT_FALSE(ignore);
  }
  // A dynamic task accepts any same-status report as a no-op.
  for (int8_t status : {JOB_TASK_STATUS_NULL, JOB_TASK_STATUS_INIT, JOB_TASK_STATUS_EXEC,
                        JOB_TASK_STATUS_PART_SUCC, JOB_TASK_STATUS_SUCC, JOB_TASK_STATUS_FAIL,
                        JOB_TASK_STATUS_DROP}) {
    bool ignore = false;
    EXPECT_EQ(TSDB_CODE_SUCCESS, validate(status, status, true, &ignore));
    EXPECT_TRUE(ignore);
  }

  // Valid transitions.
  const struct {
    int8_t from;
    int8_t to;
  } valid[] = {
      {JOB_TASK_STATUS_NULL, JOB_TASK_STATUS_EXEC},
      {JOB_TASK_STATUS_NULL, JOB_TASK_STATUS_INIT},
      {JOB_TASK_STATUS_NULL, JOB_TASK_STATUS_FAIL},
      {JOB_TASK_STATUS_INIT, JOB_TASK_STATUS_EXEC},
      {JOB_TASK_STATUS_INIT, JOB_TASK_STATUS_DROP},
      {JOB_TASK_STATUS_INIT, JOB_TASK_STATUS_FAIL},
      {JOB_TASK_STATUS_EXEC, JOB_TASK_STATUS_PART_SUCC},
      {JOB_TASK_STATUS_EXEC, JOB_TASK_STATUS_SUCC},
      {JOB_TASK_STATUS_EXEC, JOB_TASK_STATUS_FAIL},
      {JOB_TASK_STATUS_EXEC, JOB_TASK_STATUS_DROP},
      {JOB_TASK_STATUS_PART_SUCC, JOB_TASK_STATUS_EXEC},
      {JOB_TASK_STATUS_PART_SUCC, JOB_TASK_STATUS_SUCC},
      {JOB_TASK_STATUS_PART_SUCC, JOB_TASK_STATUS_FAIL},
      {JOB_TASK_STATUS_PART_SUCC, JOB_TASK_STATUS_DROP},
      {JOB_TASK_STATUS_SUCC, JOB_TASK_STATUS_DROP},
      {JOB_TASK_STATUS_SUCC, JOB_TASK_STATUS_FAIL},
      {JOB_TASK_STATUS_FAIL, JOB_TASK_STATUS_DROP},
      {JOB_TASK_STATUS_DROP, JOB_TASK_STATUS_FAIL},
      {JOB_TASK_STATUS_DROP, JOB_TASK_STATUS_PART_SUCC},
  };
  for (const auto& item : valid) {
    SCOPED_TRACE(::testing::Message() << (int)item.from << "->" << (int)item.to);
    bool ignore = true;
    EXPECT_EQ(TSDB_CODE_SUCCESS, validate(item.from, item.to, false, &ignore));
    EXPECT_FALSE(ignore);
  }

  // SUCC -> PART_SUCC has its own retry code; other terminal/upward transitions are invalid.
  {
    bool ignore = true;
    EXPECT_EQ(TSDB_CODE_QRY_TASK_SUCC_TO_PARTSUSS,
              validate(JOB_TASK_STATUS_SUCC, JOB_TASK_STATUS_PART_SUCC, false, &ignore));
    EXPECT_FALSE(ignore);
  }
  const struct {
    int8_t from;
    int8_t to;
  } invalid[] = {
      {JOB_TASK_STATUS_NULL, JOB_TASK_STATUS_SUCC},
      {JOB_TASK_STATUS_NULL, JOB_TASK_STATUS_PART_SUCC},
      {JOB_TASK_STATUS_NULL, JOB_TASK_STATUS_DROP},
      {JOB_TASK_STATUS_INIT, JOB_TASK_STATUS_SUCC},
      {JOB_TASK_STATUS_INIT, JOB_TASK_STATUS_PART_SUCC},
      {JOB_TASK_STATUS_EXEC, JOB_TASK_STATUS_NULL},
      {JOB_TASK_STATUS_EXEC, JOB_TASK_STATUS_INIT},
      {JOB_TASK_STATUS_SUCC, JOB_TASK_STATUS_EXEC},
      {JOB_TASK_STATUS_SUCC, JOB_TASK_STATUS_NULL},
      {JOB_TASK_STATUS_FAIL, JOB_TASK_STATUS_SUCC},
      {JOB_TASK_STATUS_FAIL, JOB_TASK_STATUS_EXEC},
      {JOB_TASK_STATUS_DROP, JOB_TASK_STATUS_SUCC},
      {JOB_TASK_STATUS_DROP, JOB_TASK_STATUS_EXEC},
      {JOB_TASK_STATUS_MAX, JOB_TASK_STATUS_DROP},
  };
  for (const auto& item : invalid) {
    SCOPED_TRACE(::testing::Message() << (int)item.from << "->" << (int)item.to);
    bool ignore = true;
    EXPECT_EQ(TSDB_CODE_APP_ERROR, validate(item.from, item.to, false, &ignore));
    EXPECT_FALSE(ignore);
  }

  // Disabling status validation accepts every report and leaves the ignore flag untouched.
  gQWDebug.statusEnable = false;
  bool ignore = false;
  EXPECT_EQ(TSDB_CODE_SUCCESS, validate(JOB_TASK_STATUS_SUCC, JOB_TASK_STATUS_EXEC, false, &ignore));
  EXPECT_FALSE(ignore);

  gQWDebug.statusEnable = savedStatusEnable;
}

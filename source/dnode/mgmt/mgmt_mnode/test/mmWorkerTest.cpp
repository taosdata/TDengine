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

#include <gtest/gtest.h>

#include "tdTestSeam.h"

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

extern "C" {
#include "mmInt.h"
#include "mndInt.h"
#include "mndTrans.h"
#include "streamReader.h"
#include "tglobal.h"
#include "tmsgcb.h"
#include "vnodeInt.h"
}

extern "C" int32_t mmDispatchStreamHbMsg(SDispatchWorkerPool* pPool, void* pParam, int32_t* pWorkerIdx);

// Regression guard for the xnode dispatch split.
//
// Every mnode handler that blocks on an HTTP call into xnoded must run on the
// dedicated `mnode-xnode-call` worker. xnoded writes job/task state back to
// mnode from inside those requests (for example, the drain handler persists
// ALTER XNODE JOB while mnode waits for the drain response), so running them on
// the single mnode-write worker deadlocks both sides until the request times
// out. Only the xnoded-facing status writes, which never call xnoded, may stay
// on mnode-write.
TEST(MgmtMnodeXnodeDispatchTest, ControlCallsNeverShareTheWriteWorker) {
  SArray *pHandles = mmGetMsgHandles();
  ASSERT_NE(pHandles, nullptr);

  auto findHandle = [pHandles](tmsg_t msgType) -> SMgmtHandle * {
    for (int32_t i = 0; i < (int32_t)taosArrayGetSize(pHandles); ++i) {
      auto *pHandle = static_cast<SMgmtHandle *>(taosArrayGet(pHandles, i));
      if (pHandle != nullptr && pHandle->msgType == msgType) return pHandle;
    }
    return nullptr;
  };

  // SQL commands whose handler issues a blocking xnoded HTTP request.
  const tmsg_t controlCalls[] = {
      TDMT_MND_CREATE_XNODE,          TDMT_MND_UPDATE_XNODE,       TDMT_MND_DROP_XNODE,
      TDMT_MND_DRAIN_XNODE,           TDMT_MND_UNDRAIN_XNODE,      TDMT_MND_RESTART_XNODE,
      TDMT_MND_CREATE_XNODE_TASK,     TDMT_MND_START_XNODE_TASK,   TDMT_MND_STOP_XNODE_TASK,
      TDMT_MND_DROP_XNODE_TASK,       TDMT_MND_REBALANCE_XNODE_JOB,
      TDMT_MND_REBALANCE_XNODE_JOBS_WHERE,
      TDMT_MND_CREATE_XNODE_AGENT,    TDMT_MND_DROP_XNODE_AGENT,
  };
  for (tmsg_t msgType : controlCalls) {
    SMgmtHandle *pHandle = findHandle(msgType);
    ASSERT_NE(pHandle, nullptr) << "missing dispatch entry for message type " << msgType;
    EXPECT_EQ(pHandle->msgFp, (NodeMsgFp)mmPutMsgToXnodeCallQueue)
        << "xnode control call " << msgType << " must not run on mnode-write";
  }

  // Confirmation cannot wait behind XNode lifecycle calls, and soliciting
  // peer votes must never block metadata writes.
  for (tmsg_t msgType : {TDMT_MND_XNODE_CONFIRM_CONTROLLER, TDMT_MND_XNODE_CHECK_REPLICA}) {
    SMgmtHandle *pHandle = findHandle(msgType);
    ASSERT_NE(pHandle, nullptr);
    EXPECT_EQ(pHandle->msgFp, (NodeMsgFp)mmPutMsgToReadQueue);
  }

  // Messages xnoded itself sends as SQL to persist job/task state. They only
  // touch SDB and must stay ordered on mnode-write.
  const tmsg_t statusWrites[] = {
      TDMT_MND_UPDATE_XNODE_TASK, TDMT_MND_UPDATE_XNODE_JOB,
      TDMT_MND_CREATE_XNODE_JOB,  TDMT_MND_DROP_XNODE_JOB,
      TDMT_MND_UPDATE_XNODE_AGENT,
  };
  for (tmsg_t msgType : statusWrites) {
    SMgmtHandle *pHandle = findHandle(msgType);
    ASSERT_NE(pHandle, nullptr) << "missing dispatch entry for message type " << msgType;
    EXPECT_EQ(pHandle->msgFp, (NodeMsgFp)mmPutMsgToWriteQueue)
        << "status write " << msgType << " must stay on mnode-write";
  }

  taosArrayDestroy(pHandles);
}

TEST(MgmtMnodeStreamHbDispatchTest, RejectsMissingOrShortHeader) {
  SRpcMsg             msg = {};
  int32_t             workerIdx = -1;
  SStreamMsgGrpHeader header = {};
  msg.pCont = &header;
  for (int32_t length : {0, 1, static_cast<int32_t>(sizeof(header)) - 1}) {
    msg.contLen = length;
    workerIdx = -1;
    ASSERT_EQ(mmDispatchStreamHbMsg(nullptr, &msg, &workerIdx), TSDB_CODE_INVALID_MSG);
    EXPECT_EQ(workerIdx, -1);
  }

  msg.pCont = nullptr;
  msg.contLen = 0;
  workerIdx = -1;
  EXPECT_EQ(mmDispatchStreamHbMsg(nullptr, &msg, &workerIdx), TSDB_CODE_INVALID_MSG);
  EXPECT_EQ(workerIdx, -1);
}

TEST(MgmtMnodeStreamHbDispatchTest, RejectsInvalidGroupAndAcceptsValidHeader) {
  SStreamMsgGrpHeader header = {};
  SRpcMsg             msg = {};
  msg.pCont = &header;
  msg.contLen = sizeof(header);
  int32_t workerIdx = -1;

  for (int32_t gid : {-1, STREAM_MAX_GROUP_NUM}) {
    header.streamGid = gid;
    workerIdx = -1;
    EXPECT_EQ(mmDispatchStreamHbMsg(nullptr, &msg, &workerIdx), TSDB_CODE_INVALID_MSG);
    EXPECT_EQ(workerIdx, -1);
  }

  SDispatchWorkerPool pool = {};
  pool.num = 3;
  header.streamGid = STREAM_MAX_GROUP_NUM - 1;
  EXPECT_EQ(mmDispatchStreamHbMsg(&pool, &msg, &workerIdx), TSDB_CODE_SUCCESS);
  EXPECT_EQ(workerIdx, header.streamGid % pool.num);
}

namespace {

constexpr auto kWaitTimeout = std::chrono::seconds(5);

struct ObservedItem {
  void*   handle;
  void*   payload;
  int32_t responseCode;
  int32_t responses;
  int32_t frees;
};

struct ReaderSideEffectCounts {
  int32_t initStorage;
  int32_t destroyTask;
  int32_t createTask;
  int32_t resetScan;
  int32_t                  finishGroupRead;
  EQueryTableScanResetMode resetMode = QUERY_TABLE_SCAN_RESET_FRESH;
  int32_t setTaskId;
  int32_t                  configureGroupOutput;
  int32_t updateOperator;
  int32_t setStreamGen;
  int32_t setScalarExtra;
  int32_t executeTask;
};

std::mutex                gMutex;
std::condition_variable   gCv;
std::vector<ObservedItem> gItems;
SMnodeMgmt*               gMgmt = nullptr;
bool                      gBlockFirstResponse = false;
bool                      gFirstResponseEntered = false;
bool                      gReleaseFirstResponse = false;
bool                      gResponseBarrierTimedOut = false;
int32_t                   gCleanupSignals = 0;
int32_t                   gHandlerCalls = 0;
SArray*                   gReaderCalcInfos = nullptr;
ReaderSideEffectCounts    gReaderSideEffects = {};
int32_t                   gReuseReaderResetCode = TSDB_CODE_SUCCESS;

ObservedItem* findByHandle(void* handle) {
  for (auto& item : gItems) {
    if (item.handle == handle) return &item;
  }
  return nullptr;
}

ObservedItem* findByPayload(void* payload) {
  for (auto& item : gItems) {
    if (item.payload == payload) return &item;
  }
  return nullptr;
}

int32_t businessHandler(SRpcMsg*) {
  std::lock_guard<std::mutex> lock(gMutex);
  ++gHandlerCalls;
  gCv.notify_all();
  return TSDB_CODE_SUCCESS;
}

bool waitUntil(const std::function<bool()>& predicate) {
  std::unique_lock<std::mutex> lock(gMutex);
  return gCv.wait_for(lock, kWaitTimeout, predicate);
}

class MgmtMnodeWorkerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    {
      std::lock_guard<std::mutex> lock(gMutex);
      gItems.clear();
      gMgmt = &mgmt_;
      gBlockFirstResponse = false;
      gFirstResponseEntered = false;
      gReleaseFirstResponse = false;
      gResponseBarrierTimedOut = false;
      gCleanupSignals = 0;
      gHandlerCalls = 0;
      gReaderSideEffects = {};
      gReuseReaderResetCode = TSDB_CODE_SUCCESS;
    }
    gReaderCalcInfos = nullptr;

    savedQueryThreads_ = tsNumOfMnodeQueryThreads;
    savedFetchThreads_ = tsNumOfMnodeFetchThreads;
    savedReadThreads_ = tsNumOfMnodeReadThreads;
    savedQueryThreadsTotal_ = tsNumOfQueryThreads;
    savedQueueMemoryAllowed_ = tsQueueMemoryAllowed;
    tsNumOfMnodeQueryThreads = 1;
    tsNumOfMnodeFetchThreads = 1;
    tsNumOfMnodeReadThreads = 1;
    tsQueueMemoryAllowed = 1024 * 1024;

    ASSERT_EQ(0, taosThreadRwlockInit(&mnode_.lock, nullptr));
    ASSERT_EQ(0, taosThreadRwlockInit(&mgmt_.lock, nullptr));
    mnode_.stopped = true;
    mnode_.msgFp[TMSG_INDEX(TDMT_MND_CREATE_STREAM)] = businessHandler;
    mgmt_.pMnode = &mnode_;
    ASSERT_EQ(TSDB_CODE_SUCCESS, mmStartWorker(&mgmt_));

    msgCb_.mgmt = reinterpret_cast<SMgmtWrapper*>(&mgmt_);
    msgCb_.putToQueueFp = reinterpret_cast<PutToQueueFp>(mmPutMsgToQueue);
  }

  void TearDown() override {
    if (!workersStopped_) mmStopWorker(&mgmt_);
    taosThreadRwlockDestroy(&mgmt_.lock);
    taosThreadRwlockDestroy(&mnode_.lock);
    tsNumOfMnodeQueryThreads = savedQueryThreads_;
    tsNumOfMnodeFetchThreads = savedFetchThreads_;
    tsNumOfMnodeReadThreads = savedReadThreads_;
    tsNumOfQueryThreads = savedQueryThreadsTotal_;
    tsQueueMemoryAllowed = savedQueueMemoryAllowed_;
    std::lock_guard<std::mutex> lock(gMutex);
    gMgmt = nullptr;
    gItems.clear();
    taosArrayDestroy(gReaderCalcInfos);
    gReaderCalcInfos = nullptr;
  }

  void enqueue(void* handle) {
    void* payload = rpcMallocCont(16);
    ASSERT_NE(nullptr, payload);
    {
      std::lock_guard<std::mutex> lock(gMutex);
      gItems.push_back({handle, payload, TSDB_CODE_SUCCESS, 0, 0});
    }
    SRpcMsg msg = {};
    msg.msgType = TDMT_MND_CREATE_STREAM;
    msg.pCont = payload;
    msg.contLen = 16;
    msg.info.handle = handle;
    ASSERT_EQ(TSDB_CODE_SUCCESS, tmsgPutToQueue(&msgCb_, WRITE_QUEUE, &msg));
    EXPECT_EQ(nullptr, msg.pCont);
  }

  void stopWorkers() {
    mmStopWorker(&mgmt_);
    workersStopped_ = true;
  }

  SMnode     mnode_ = {};
  SMnodeMgmt mgmt_ = {};
  SMsgCb     msgCb_ = {};
  bool       workersStopped_ = false;
  int32_t    savedQueryThreads_ = 0;
  int32_t    savedFetchThreads_ = 0;
  int32_t    savedReadThreads_ = 0;
  int32_t    savedQueryThreadsTotal_ = 0;
  int64_t    savedQueueMemoryAllowed_ = 0;
};

TEST_F(MgmtMnodeWorkerTest, XnodeWritesUseTheSingleWriteThreadAndReturnItsResult) {
  struct WriteProbe {
    SMnodeMgmt *mgmt;
    int32_t calls;
    bool onWriteThread;
    int32_t nestedResult;
  } probe = {&mgmt_, 0, false, 0};
  auto run = [](SMnode *node, void *arg) -> int32_t {
    auto *probe = static_cast<WriteProbe *>(arg);
    auto *pool = static_cast<SQWorkerPool *>(probe->mgmt->writeWorker.pool);
    ++probe->calls;
    probe->onWriteThread = node == probe->mgmt->pMnode && pool->num == 1 &&
                           taosThreadEqual(taosThreadSelf(), pool->workers[0].thread);
    EXPECT_TRUE(mndWriteContextActive());
    probe->nestedResult = mmRunXnodeWrite(probe->mgmt, [](SMnode *, void *) -> int32_t { return 0; }, nullptr);
    return TSDB_CODE_MND_TRANS_CONFLICT;
  };
  EXPECT_EQ(mmRunXnodeWrite(&mgmt_, run, &probe), TSDB_CODE_MND_TRANS_CONFLICT);
  EXPECT_TRUE(probe.onWriteThread);
  EXPECT_EQ(probe.nestedResult, TSDB_CODE_INTERNAL_ERROR);
  mgmt_.stopped = true;
  EXPECT_EQ(mmRunXnodeWrite(&mgmt_, run, &probe), TSDB_CODE_MNODE_STOPPED);
  EXPECT_EQ(probe.calls, 1);
  EXPECT_EQ(mgmt_.refCount, 0);
}

TEST_F(MgmtMnodeWorkerTest, XnodeWritesRejectMultiWorkerPool) {
  auto *pool = static_cast<SQWorkerPool *>(mgmt_.writeWorker.pool);
  ASSERT_EQ(1, pool->max);
  pool->max = 2;
  int32_t code = mmRunXnodeWrite(&mgmt_, [](SMnode *, void *) -> int32_t { return 0; }, nullptr);
  pool->max = 1;
  EXPECT_EQ(TSDB_CODE_INTERNAL_ERROR, code);
  EXPECT_EQ(0, mgmt_.refCount);
  EXPECT_TRUE(taosQueueEmpty(mgmt_.xnodeWriteQueue));
}

TEST_F(MgmtMnodeWorkerTest, RejectedXnodeWriteReleasesReferenceAndAllowsRetry) {
  int32_t calls = 0;
  auto run = [](SMnode *, void *arg) -> int32_t {
    ++*static_cast<int32_t *>(arg);
    return TSDB_CODE_SUCCESS;
  };
  taosSetQueueMemoryCapacity(mgmt_.xnodeWriteQueue, 1);
  EXPECT_EQ(TSDB_CODE_UTIL_QUEUE_OUT_OF_MEMORY, mmRunXnodeWrite(&mgmt_, run, &calls));
  EXPECT_EQ(0, mgmt_.refCount);
  EXPECT_EQ(0, calls);
  taosSetQueueMemoryCapacity(mgmt_.xnodeWriteQueue, 0);
  EXPECT_EQ(TSDB_CODE_SUCCESS, mmRunXnodeWrite(&mgmt_, run, &calls));
  EXPECT_EQ(1, calls);
}

TEST_F(MgmtMnodeWorkerTest, DiscardedXnodeWriteWakesCallerWithoutRunningCallback) {
  auto *pool = static_cast<SQWorkerPool *>(mgmt_.writeWorker.pool);
  taosRemoveFromQset(pool->qset, mgmt_.xnodeWriteQueue);
  int32_t result = TSDB_CODE_SUCCESS;
  bool    called = false;
  std::thread caller([&] {
    result = mmRunXnodeWrite(&mgmt_, [](SMnode *, void *arg) -> int32_t {
      *static_cast<bool *>(arg) = true;
      return TSDB_CODE_SUCCESS;
    }, &called);
  });

  void *item = nullptr;
  auto  deadline = std::chrono::steady_clock::now() + kWaitTimeout;
  do {
    taosReadQitem(mgmt_.xnodeWriteQueue, &item);
    if (item != nullptr) break;
    taosMsleep(1);
  } while (std::chrono::steady_clock::now() < deadline);
  EXPECT_NE(nullptr, item);
  if (item != nullptr) {
    taosFreeQueueItem(mgmt_.xnodeWriteQueue, item);
  } else {
    EXPECT_EQ(0, taosAddIntoQset(pool->qset, mgmt_.xnodeWriteQueue, &mgmt_));
    taosQsetThreadResume(pool->qset);
  }
  caller.join();
  EXPECT_FALSE(called);
  EXPECT_EQ(TSDB_CODE_MNODE_STOPPED, result);
  EXPECT_EQ(0, mgmt_.refCount);
}

TEST_F(MgmtMnodeWorkerTest, StoppingPrecheckRespondsAndFreesAcceptedPayload) {
  void* handle = reinterpret_cast<void*>(static_cast<uintptr_t>(0x1001));
  enqueue(handle);

  ASSERT_TRUE(waitUntil([&] {
    ObservedItem* item = findByHandle(handle);
    return item != nullptr && item->responses == 1 && item->frees == 1;
  }));
  stopWorkers();

  std::lock_guard<std::mutex> lock(gMutex);
  ASSERT_EQ(1U, gItems.size());
  EXPECT_EQ(1, gItems[0].responses);
  EXPECT_EQ(TSDB_CODE_APP_IS_STOPPING, gItems[0].responseCode);
  EXPECT_EQ(1, gItems[0].frees);
  EXPECT_EQ(0, gHandlerCalls);
}

TEST_F(MgmtMnodeWorkerTest, StopDrainsEveryAcceptedWriteItemBeforeCleanupReturns) {
  constexpr int32_t kItemCount = 4;
  {
    std::lock_guard<std::mutex> lock(gMutex);
    gBlockFirstResponse = true;
  }

  enqueue(reinterpret_cast<void*>(static_cast<uintptr_t>(0x2001)));
  ASSERT_TRUE(waitUntil([] { return gFirstResponseEntered; }));

  for (int32_t i = 1; i < kItemCount; ++i) {
    enqueue(reinterpret_cast<void*>(static_cast<uintptr_t>(0x2001 + i)));
  }

  std::thread stopThread([this] { stopWorkers(); });
  const bool  cleanupSignaled = waitUntil([] { return gCleanupSignals == 1; });
  {
    std::lock_guard<std::mutex> lock(gMutex);
    EXPECT_FALSE(gReleaseFirstResponse);
    gReleaseFirstResponse = true;
  }
  gCv.notify_all();
  stopThread.join();

  ASSERT_TRUE(cleanupSignaled);

  std::lock_guard<std::mutex> lock(gMutex);
  ASSERT_EQ(static_cast<size_t>(kItemCount), gItems.size());
  EXPECT_EQ(1, gCleanupSignals);
  EXPECT_FALSE(gResponseBarrierTimedOut);
  EXPECT_EQ(0, gHandlerCalls);
  for (const auto& item : gItems) {
    EXPECT_EQ(1, item.responses);
    EXPECT_EQ(TSDB_CODE_APP_IS_STOPPING, item.responseCode);
    EXPECT_EQ(1, item.frees);
  }
}

TEST_F(MgmtMnodeWorkerTest, StreamReaderQueueRejectsMissingNestedPolicy) {
  SStreamTriggerReaderCalcInfo calcInfo = {};
  calcInfo.requiresContextPolicy = true;
  gReaderCalcInfos = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(gReaderCalcInfos, nullptr);
  SStreamTriggerReaderCalcInfo* pCalcInfo = &calcInfo;
  ASSERT_NE(taosArrayPush(gReaderCalcInfos, &pCalcInfo), nullptr);

  SStreamRuntimeFuncInfo runtime = {};
  runtime.groupId = 101;
  runtime.sessionId = 33;
  runtime.curIdx = 0;
  SResFetchReq request = {};
  request.queryId = 11;
  request.taskId = 22;
  request.execId = 0;
  request.reset = true;
  request.pStRtFuncInfo = &runtime;
  const int32_t size = tSerializeSResFetchReq(nullptr, 0, &request, false, false);
  ASSERT_GT(size, 0);

  SRpcMsg* msg = nullptr;
  ASSERT_EQ(taosAllocateQitem(sizeof(SRpcMsg), RPC_QITEM, size, reinterpret_cast<void**>(&msg)), TSDB_CODE_SUCCESS);
  ASSERT_NE(msg, nullptr);
  msg->msgType = TDMT_STREAM_FETCH;
  msg->contLen = size;
  msg->pCont = rpcMallocCont(size);
  ASSERT_NE(msg->pCont, nullptr);
  ASSERT_EQ(tSerializeSResFetchReq(msg->pCont, size, &request, false, false), size);
  msg->info.handle = reinterpret_cast<void*>(static_cast<uintptr_t>(0x3001));
  {
    std::lock_guard<std::mutex> lock(gMutex);
    gItems.push_back({msg->info.handle, msg->pCont, TSDB_CODE_SUCCESS, 0, 0});
  }

  ASSERT_EQ(mmPutMsgToStreamReaderQueue(&mgmt_, msg), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(waitUntil([] {
    ObservedItem* item = findByHandle(reinterpret_cast<void*>(static_cast<uintptr_t>(0x3001)));
    return item != nullptr && item->responses == 1 && item->frees == 1;
  }));

  std::lock_guard<std::mutex> lock(gMutex);
  const ObservedItem*         item = findByHandle(reinterpret_cast<void*>(static_cast<uintptr_t>(0x3001)));
  ASSERT_NE(item, nullptr);
  EXPECT_EQ(item->responseCode, TSDB_CODE_INVALID_PARA);
}

TEST_F(MgmtMnodeWorkerTest, VnodeFetchMatchesMnodeAdmissionBeforeReaderSideEffects) {
  STableScanPhysiNode scan = {};
  scan.scan.node.type = QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN;
  SSubplan calcAst = {};
  calcAst.pNode = &scan.scan.node;

  SStreamTriggerReaderCalcInfo calcInfo = {};
  calcInfo.requiresContextPolicy = true;
  calcInfo.calcAst = &calcAst;
  calcInfo.rtInfo.execId = 73;
  calcInfo.rtInfo.funcInfo.groupId = -701;
  calcInfo.rtInfo.funcInfo.sessionId = -702;
  calcInfo.rtInfo.funcInfo.triggerType = -703;
  calcInfo.rtInfo.funcInfo.streamGen = 704;
  const SStreamRuntimeFuncInfo initialFuncInfo = calcInfo.rtInfo.funcInfo;

  gReaderCalcInfos = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(gReaderCalcInfos, nullptr);
  SStreamTriggerReaderCalcInfo* pCalcInfo = &calcInfo;
  ASSERT_NE(taosArrayPush(gReaderCalcInfos, &pCalcInfo), nullptr);

  SStreamRuntimeFuncInfo runtime = {};
  runtime.groupId = 101;
  runtime.sessionId = 33;
  runtime.curIdx = 0;
  SResFetchReq request = {};
  request.queryId = 11;
  request.taskId = 22;
  request.execId = 0;
  request.reset = true;
  request.pStRtFuncInfo = &runtime;

  const int32_t size = tSerializeSResFetchReq(nullptr, 0, &request, false, false);
  ASSERT_GT(size, 0);
  std::vector<uint8_t> wire(size);
  ASSERT_EQ(tSerializeSResFetchReq(wire.data(), size, &request, false, false), size);

  void* const mnodeHandle = reinterpret_cast<void*>(static_cast<uintptr_t>(0x4001));
  SRpcMsg*    mnodeMsg = nullptr;
  ASSERT_EQ(taosAllocateQitem(sizeof(SRpcMsg), RPC_QITEM, size, reinterpret_cast<void**>(&mnodeMsg)),
            TSDB_CODE_SUCCESS);
  ASSERT_NE(mnodeMsg, nullptr);
  mnodeMsg->msgType = TDMT_STREAM_FETCH;
  mnodeMsg->contLen = size;
  mnodeMsg->pCont = rpcMallocCont(size);
  ASSERT_NE(mnodeMsg->pCont, nullptr);
  std::memcpy(mnodeMsg->pCont, wire.data(), wire.size());
  mnodeMsg->info.handle = mnodeHandle;
  {
    std::lock_guard<std::mutex> lock(gMutex);
    gItems.push_back({mnodeHandle, mnodeMsg->pCont, TSDB_CODE_SUCCESS, 0, 0});
  }

  ASSERT_EQ(mmPutMsgToStreamReaderQueue(&mgmt_, mnodeMsg), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(waitUntil([mnodeHandle] {
    ObservedItem* item = findByHandle(mnodeHandle);
    return item != nullptr && item->responses == 1 && item->frees == 1;
  }));

  void* const vnodeHandle = reinterpret_cast<void*>(static_cast<uintptr_t>(0x4002));
  SRpcMsg     vnodeMsg = {};
  vnodeMsg.msgType = TDMT_STREAM_FETCH;
  vnodeMsg.contLen = size;
  vnodeMsg.pCont = rpcMallocCont(size);
  ASSERT_NE(vnodeMsg.pCont, nullptr);
  std::memcpy(vnodeMsg.pCont, wire.data(), wire.size());
  vnodeMsg.info.handle = vnodeHandle;
  {
    std::lock_guard<std::mutex> lock(gMutex);
    gItems.push_back({vnodeHandle, vnodeMsg.pCont, TSDB_CODE_SUCCESS, 0, 0});
  }

  SVnode        vnode = {};
  SQueueInfo    queueInfo = {};
  const int32_t vnodeCode = vnodeProcessStreamReaderMsg(&vnode, &vnodeMsg, &queueInfo);
  rpcFreeCont(vnodeMsg.pCont);
  vnodeMsg.pCont = nullptr;

  std::lock_guard<std::mutex> lock(gMutex);
  const ObservedItem*         mnodeItem = findByHandle(mnodeHandle);
  const ObservedItem*         vnodeItem = findByHandle(vnodeHandle);
  ASSERT_NE(mnodeItem, nullptr);
  ASSERT_NE(vnodeItem, nullptr);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, mnodeItem->responseCode);
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, vnodeCode);
  EXPECT_EQ(mnodeItem->responseCode, vnodeItem->responseCode);
  EXPECT_EQ(73, calcInfo.rtInfo.execId);
  EXPECT_EQ(0, std::memcmp(&initialFuncInfo, &calcInfo.rtInfo.funcInfo, sizeof(initialFuncInfo)));
  EXPECT_EQ(0, gReaderSideEffects.initStorage);
  EXPECT_EQ(0, gReaderSideEffects.destroyTask);
  EXPECT_EQ(0, gReaderSideEffects.createTask);
  EXPECT_EQ(0, gReaderSideEffects.resetScan);
  EXPECT_EQ(0, gReaderSideEffects.finishGroupRead);
  EXPECT_EQ(0, gReaderSideEffects.setTaskId);
  EXPECT_EQ(0, gReaderSideEffects.configureGroupOutput);
  EXPECT_EQ(0, gReaderSideEffects.updateOperator);
  EXPECT_EQ(0, gReaderSideEffects.setStreamGen);
  EXPECT_EQ(0, gReaderSideEffects.setScalarExtra);
  EXPECT_EQ(0, gReaderSideEffects.executeTask);
}

TEST_F(MgmtMnodeWorkerTest, VnodeReuseFetchPassesReaderReuseResetMode) {
  STableScanPhysiNode scan = {};
  scan.scan.node.type = QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN;
  SSubplan calcAst = {};
  calcAst.pNode = &scan.scan.node;

  SStreamTriggerReaderCalcInfo calcInfo = {};
  calcInfo.calcAst = &calcAst;
  calcInfo.pTaskInfo = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x5001));
  calcInfo.requiresContextPolicy = false;
  gReaderCalcInfos = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(gReaderCalcInfos, nullptr);
  SStreamTriggerReaderCalcInfo* pCalcInfo = &calcInfo;
  ASSERT_NE(taosArrayPush(gReaderCalcInfos, &pCalcInfo), nullptr);

  SStreamRuntimeFuncInfo runtime = {};
  SResFetchReq           request = {};
  request.queryId = 11;
  request.taskId = 22;
  request.execId = 0;
  request.reset = true;
  request.reuseReader = true;
  request.pStRtFuncInfo = &runtime;
  const int32_t size = tSerializeSResFetchReq(nullptr, 0, &request, false, false);
  ASSERT_GT(size, 0);

  SRpcMsg msg = {};
  msg.msgType = TDMT_STREAM_FETCH;
  msg.contLen = size;
  msg.pCont = rpcMallocCont(size);
  ASSERT_NE(msg.pCont, nullptr);
  ASSERT_EQ(tSerializeSResFetchReq(msg.pCont, size, &request, false, false), size);
  msg.info.handle = reinterpret_cast<void*>(static_cast<uintptr_t>(0x5002));
  {
    std::lock_guard<std::mutex> lock(gMutex);
    gItems.push_back({msg.info.handle, msg.pCont, TSDB_CODE_SUCCESS, 0, 0});
  }

  SVnode     vnode = {};
  SQueueInfo queueInfo = {};
  EXPECT_EQ(TSDB_CODE_SUCCESS, vnodeProcessStreamReaderMsg(&vnode, &msg, &queueInfo));
  rpcFreeCont(msg.pCont);
  msg.pCont = nullptr;
  tDestroyStRtFuncInfo(&calcInfo.rtInfo.funcInfo);

  std::lock_guard<std::mutex> lock(gMutex);
  EXPECT_EQ(1, gReaderSideEffects.resetScan);
  EXPECT_EQ(2, gReaderSideEffects.finishGroupRead);
  EXPECT_EQ(QUERY_TABLE_SCAN_RESET_REUSE_READER, gReaderSideEffects.resetMode);
  EXPECT_EQ(1, gReaderSideEffects.configureGroupOutput);
  EXPECT_EQ(0, gReaderSideEffects.destroyTask);
  EXPECT_EQ(0, gReaderSideEffects.createTask);
}

TEST_F(MgmtMnodeWorkerTest, VnodeReuseFetchFallsBackToFreshResetForUnsupportedScan) {
  SSystemTableScanPhysiNode scan = {};
  scan.scan.node.type = QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN;
  SSubplan calcAst = {};
  calcAst.pNode = &scan.scan.node;

  SStreamTriggerReaderCalcInfo calcInfo = {};
  calcInfo.calcAst = &calcAst;
  calcInfo.pTaskInfo = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x5001));
  calcInfo.requiresContextPolicy = false;
  gReaderCalcInfos = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(gReaderCalcInfos, nullptr);
  SStreamTriggerReaderCalcInfo* pCalcInfo = &calcInfo;
  ASSERT_NE(taosArrayPush(gReaderCalcInfos, &pCalcInfo), nullptr);

  SStreamRuntimeFuncInfo runtime = {};
  SResFetchReq           request = {};
  request.queryId = 11;
  request.taskId = 22;
  request.execId = 0;
  request.reset = true;
  request.reuseReader = true;
  request.pStRtFuncInfo = &runtime;
  const int32_t size = tSerializeSResFetchReq(nullptr, 0, &request, false, false);
  ASSERT_GT(size, 0);

  SRpcMsg msg = {};
  msg.msgType = TDMT_STREAM_FETCH;
  msg.contLen = size;
  msg.pCont = rpcMallocCont(size);
  ASSERT_NE(msg.pCont, nullptr);
  ASSERT_EQ(tSerializeSResFetchReq(msg.pCont, size, &request, false, false), size);
  msg.info.handle = reinterpret_cast<void*>(static_cast<uintptr_t>(0x5004));
  {
    std::lock_guard<std::mutex> lock(gMutex);
    gItems.push_back({msg.info.handle, msg.pCont, TSDB_CODE_SUCCESS, 0, 0});
    gReuseReaderResetCode = TSDB_CODE_INVALID_PARA;
  }

  SVnode     vnode = {};
  SQueueInfo queueInfo = {};
  EXPECT_EQ(TSDB_CODE_SUCCESS, vnodeProcessStreamReaderMsg(&vnode, &msg, &queueInfo));
  rpcFreeCont(msg.pCont);
  msg.pCont = nullptr;
  tDestroyStRtFuncInfo(&calcInfo.rtInfo.funcInfo);

  std::lock_guard<std::mutex> lock(gMutex);
  EXPECT_EQ(1, gReaderSideEffects.resetScan);
  EXPECT_EQ(QUERY_TABLE_SCAN_RESET_FRESH, gReaderSideEffects.resetMode);
  EXPECT_EQ(1, gReaderSideEffects.configureGroupOutput);
  EXPECT_EQ(0, gReaderSideEffects.destroyTask);
  EXPECT_EQ(0, gReaderSideEffects.createTask);
  EXPECT_EQ(1, gReaderSideEffects.executeTask);
}

TEST_F(MgmtMnodeWorkerTest, VnodeReuseFetchWithoutExistingResettableTaskFailsBeforeSideEffects) {
  STableScanPhysiNode scan = {};
  scan.scan.node.type = QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN;
  SSubplan calcAst = {};
  calcAst.pNode = &scan.scan.node;

  SStreamTriggerReaderCalcInfo calcInfo = {};
  calcInfo.calcAst = &calcAst;
  calcInfo.pTaskInfo = nullptr;
  calcInfo.requiresContextPolicy = false;
  gReaderCalcInfos = taosArrayInit(1, POINTER_BYTES);
  ASSERT_NE(gReaderCalcInfos, nullptr);
  SStreamTriggerReaderCalcInfo* pCalcInfo = &calcInfo;
  ASSERT_NE(taosArrayPush(gReaderCalcInfos, &pCalcInfo), nullptr);

  SStreamRuntimeFuncInfo runtime = {};
  SResFetchReq           request = {};
  request.queryId = 11;
  request.taskId = 22;
  request.execId = 0;
  request.reset = true;
  request.reuseReader = true;
  request.pStRtFuncInfo = &runtime;
  const int32_t size = tSerializeSResFetchReq(nullptr, 0, &request, false, false);
  ASSERT_GT(size, 0);

  SRpcMsg msg = {};
  msg.msgType = TDMT_STREAM_FETCH;
  msg.contLen = size;
  msg.pCont = rpcMallocCont(size);
  ASSERT_NE(msg.pCont, nullptr);
  ASSERT_EQ(tSerializeSResFetchReq(msg.pCont, size, &request, false, false), size);
  msg.info.handle = reinterpret_cast<void*>(static_cast<uintptr_t>(0x5003));
  {
    std::lock_guard<std::mutex> lock(gMutex);
    gItems.push_back({msg.info.handle, msg.pCont, TSDB_CODE_SUCCESS, 0, 0});
  }

  SVnode     vnode = {};
  SQueueInfo queueInfo = {};
  EXPECT_NE(TSDB_CODE_SUCCESS, vnodeProcessStreamReaderMsg(&vnode, &msg, &queueInfo));
  rpcFreeCont(msg.pCont);
  msg.pCont = nullptr;

  std::lock_guard<std::mutex> lock(gMutex);
  EXPECT_EQ(0, gReaderSideEffects.initStorage);
  EXPECT_EQ(0, gReaderSideEffects.destroyTask);
  EXPECT_EQ(0, gReaderSideEffects.createTask);
  EXPECT_EQ(0, gReaderSideEffects.resetScan);
  EXPECT_EQ(0, gReaderSideEffects.executeTask);
  EXPECT_EQ(0, gReaderSideEffects.configureGroupOutput);
}

}  // namespace

namespace {

// The engine inside libtaosd_shared.so reads its own copy of the seam pointers,
// so the test assigns that copy.
void real_rpcFreeCont(void* pCont) { tdSeamReal_rpcFreeCont(pCont); }

void real_tSingleWorkerCleanup(SSingleWorker* pWorker) {
  void* saved = gTdSeam_tSingleWorkerCleanup;
  gTdSeam_tSingleWorkerCleanup = nullptr;
  tSingleWorkerCleanup(pWorker);
  gTdSeam_tSingleWorkerCleanup = saved;
}

using tdtestseam::seamSlot;

}  // namespace

extern "C" {

SDmNotifyHandle dmNotifyHdl = {};

int32_t seam_rpcSendResponse(const SRpcMsg* pMsg) {
  std::unique_lock<std::mutex> lock(gMutex);
  ObservedItem*                item = findByHandle(pMsg->info.handle);
  if (item == nullptr) return TSDB_CODE_SUCCESS;
  ++item->responses;
  item->responseCode = pMsg->code;
  if (gBlockFirstResponse && !gFirstResponseEntered) {
    gFirstResponseEntered = true;
    gCv.notify_all();
    if (!gCv.wait_for(lock, kWaitTimeout, [] { return gReleaseFirstResponse; })) {
      gResponseBarrierTimedOut = true;
    }
  }
  gCv.notify_all();
  void* response = pMsg->pCont;
  lock.unlock();
  real_rpcFreeCont(response);
  return TSDB_CODE_SUCCESS;
}

void seam_rpcFreeCont(void* pCont) {
  {
    std::lock_guard<std::mutex> lock(gMutex);
    ObservedItem*               item = findByPayload(pCont);
    if (item != nullptr) {
      ++item->frees;
      gCv.notify_all();
    }
  }
  real_rpcFreeCont(pCont);
}

void seam_tSingleWorkerCleanup(SSingleWorker* pWorker) {
  {
    std::lock_guard<std::mutex> lock(gMutex);
    if (gMgmt != nullptr && pWorker == &gMgmt->writeWorker) {
      EXPECT_EQ(nullptr, gMgmt->xnodeWriteQueue);
      auto *pool = static_cast<SQWorkerPool *>(pWorker->pool);
      if (pool != nullptr) EXPECT_EQ(1, taosGetQueueNumber(pool->qset));
      ++gCleanupSignals;
      gCv.notify_all();
    }
  }
  real_tSingleWorkerCleanup(pWorker);
}

void* seam_qStreamGetReaderInfo(int64_t, int64_t, void** taskAddr) {
  *taskAddr = nullptr;
  return gReaderCalcInfos;
}

bool seam_syncIsReadyForRead(int64_t) { return true; }

void seam_initStorageAPI(SStorageAPI*) {
  std::lock_guard<std::mutex> lock(gMutex);
  ++gReaderSideEffects.initStorage;
}

void seam_qDestroyTask(qTaskInfo_t) {
  std::lock_guard<std::mutex> lock(gMutex);
  ++gReaderSideEffects.destroyTask;
}

int32_t seam_qCreateStreamExecTaskInfo(qTaskInfo_t* pTaskInfo, void*, SReadHandle*, SStreamInserterParam*, int32_t,
                                         int32_t) {
  std::lock_guard<std::mutex> lock(gMutex);
  ++gReaderSideEffects.createTask;
  *pTaskInfo = reinterpret_cast<qTaskInfo_t>(static_cast<uintptr_t>(0x5001));
  return TSDB_CODE_SUCCESS;
}

bool seam_qNeedReset(qTaskInfo_t pTaskInfo) { return pTaskInfo != nullptr; }

void seam_qFinishReaderGroupRead(qTaskInfo_t) {
  std::lock_guard<std::mutex> lock(gMutex);
  ++gReaderSideEffects.finishGroupRead;
}

int32_t seam_qResetTableScan(qTaskInfo_t, SReadHandle*, EQueryTableScanResetMode mode) {
  std::lock_guard<std::mutex> lock(gMutex);
  ++gReaderSideEffects.resetScan;
  gReaderSideEffects.resetMode = mode;
  return mode == QUERY_TABLE_SCAN_RESET_REUSE_READER ? gReuseReaderResetCode : TSDB_CODE_SUCCESS;
}

int32_t seam_qSetTaskId(qTaskInfo_t, uint64_t, uint64_t) {
  std::lock_guard<std::mutex> lock(gMutex);
  ++gReaderSideEffects.setTaskId;
  return TSDB_CODE_SUCCESS;
}

int32_t seam_qEnableReaderGroupOutput(qTaskInfo_t, bool requested, bool* pEnabled) {
  std::lock_guard<std::mutex> lock(gMutex);
  ++gReaderSideEffects.configureGroupOutput;
  EXPECT_FALSE(requested);
  *pEnabled = false;
  return TSDB_CODE_SUCCESS;
}

void seam_qUpdateOperatorParam(qTaskInfo_t, void*) {
  std::lock_guard<std::mutex> lock(gMutex);
  ++gReaderSideEffects.updateOperator;
}

void seam_qSetStreamGen(qTaskInfo_t, uint64_t) {
  std::lock_guard<std::mutex> lock(gMutex);
  ++gReaderSideEffects.setStreamGen;
}

void seam_setTaskScalarExtraInfo(qTaskInfo_t) {
  std::lock_guard<std::mutex> lock(gMutex);
  ++gReaderSideEffects.setScalarExtra;
}

int32_t seam_qExecTaskOpt(qTaskInfo_t, SArray*, uint64_t*, bool* hasMore, SLocalFetch*, bool) {
  std::lock_guard<std::mutex> lock(gMutex);
  ++gReaderSideEffects.executeTask;
  *hasMore = false;
  return TSDB_CODE_SUCCESS;
}
}


namespace {

struct SeamInstaller {
  SeamInstaller() {
    *seamSlot(gTdSeam_initStorageAPI, "gTdSeam_initStorageAPI") = reinterpret_cast<void*>(&seam_initStorageAPI);
    *seamSlot(gTdSeam_qCreateStreamExecTaskInfo, "gTdSeam_qCreateStreamExecTaskInfo") = reinterpret_cast<void*>(&seam_qCreateStreamExecTaskInfo);
    *seamSlot(gTdSeam_qDestroyTask, "gTdSeam_qDestroyTask") = reinterpret_cast<void*>(&seam_qDestroyTask);
    *seamSlot(gTdSeam_qEnableReaderGroupOutput, "gTdSeam_qEnableReaderGroupOutput") = reinterpret_cast<void*>(&seam_qEnableReaderGroupOutput);
    *seamSlot(gTdSeam_qExecTaskOpt, "gTdSeam_qExecTaskOpt") = reinterpret_cast<void*>(&seam_qExecTaskOpt);
    *seamSlot(gTdSeam_qFinishReaderGroupRead, "gTdSeam_qFinishReaderGroupRead") = reinterpret_cast<void*>(&seam_qFinishReaderGroupRead);
    *seamSlot(gTdSeam_qNeedReset, "gTdSeam_qNeedReset") = reinterpret_cast<void*>(&seam_qNeedReset);
    *seamSlot(gTdSeam_qResetTableScan, "gTdSeam_qResetTableScan") = reinterpret_cast<void*>(&seam_qResetTableScan);
    *seamSlot(gTdSeam_qSetStreamGen, "gTdSeam_qSetStreamGen") = reinterpret_cast<void*>(&seam_qSetStreamGen);
    *seamSlot(gTdSeam_qSetTaskId, "gTdSeam_qSetTaskId") = reinterpret_cast<void*>(&seam_qSetTaskId);
    *seamSlot(gTdSeam_qStreamGetReaderInfo, "gTdSeam_qStreamGetReaderInfo") = reinterpret_cast<void*>(&seam_qStreamGetReaderInfo);
    *seamSlot(gTdSeam_qUpdateOperatorParam, "gTdSeam_qUpdateOperatorParam") = reinterpret_cast<void*>(&seam_qUpdateOperatorParam);
    *seamSlot(gTdSeam_rpcFreeCont, "gTdSeam_rpcFreeCont") = reinterpret_cast<void*>(&seam_rpcFreeCont);
    *seamSlot(gTdSeam_rpcSendResponse, "gTdSeam_rpcSendResponse") = reinterpret_cast<void*>(&seam_rpcSendResponse);
    *seamSlot(gTdSeam_setTaskScalarExtraInfo, "gTdSeam_setTaskScalarExtraInfo") = reinterpret_cast<void*>(&seam_setTaskScalarExtraInfo);
    *seamSlot(gTdSeam_syncIsReadyForRead, "gTdSeam_syncIsReadyForRead") = reinterpret_cast<void*>(&seam_syncIsReadyForRead);
    *seamSlot(gTdSeam_tSingleWorkerCleanup, "gTdSeam_tSingleWorkerCleanup") = reinterpret_cast<void*>(&seam_tSingleWorkerCleanup);
  }
  ~SeamInstaller() {
    *seamSlot(gTdSeam_initStorageAPI, "gTdSeam_initStorageAPI") = nullptr;
    *seamSlot(gTdSeam_qCreateStreamExecTaskInfo, "gTdSeam_qCreateStreamExecTaskInfo") = nullptr;
    *seamSlot(gTdSeam_qDestroyTask, "gTdSeam_qDestroyTask") = nullptr;
    *seamSlot(gTdSeam_qEnableReaderGroupOutput, "gTdSeam_qEnableReaderGroupOutput") = nullptr;
    *seamSlot(gTdSeam_qExecTaskOpt, "gTdSeam_qExecTaskOpt") = nullptr;
    *seamSlot(gTdSeam_qFinishReaderGroupRead, "gTdSeam_qFinishReaderGroupRead") = nullptr;
    *seamSlot(gTdSeam_qNeedReset, "gTdSeam_qNeedReset") = nullptr;
    *seamSlot(gTdSeam_qResetTableScan, "gTdSeam_qResetTableScan") = nullptr;
    *seamSlot(gTdSeam_qSetStreamGen, "gTdSeam_qSetStreamGen") = nullptr;
    *seamSlot(gTdSeam_qSetTaskId, "gTdSeam_qSetTaskId") = nullptr;
    *seamSlot(gTdSeam_qStreamGetReaderInfo, "gTdSeam_qStreamGetReaderInfo") = nullptr;
    *seamSlot(gTdSeam_qUpdateOperatorParam, "gTdSeam_qUpdateOperatorParam") = nullptr;
    *seamSlot(gTdSeam_rpcFreeCont, "gTdSeam_rpcFreeCont") = nullptr;
    *seamSlot(gTdSeam_rpcSendResponse, "gTdSeam_rpcSendResponse") = nullptr;
    *seamSlot(gTdSeam_setTaskScalarExtraInfo, "gTdSeam_setTaskScalarExtraInfo") = nullptr;
    *seamSlot(gTdSeam_syncIsReadyForRead, "gTdSeam_syncIsReadyForRead") = nullptr;
    *seamSlot(gTdSeam_tSingleWorkerCleanup, "gTdSeam_tSingleWorkerCleanup") = nullptr;
  }
};

SeamInstaller gSeamInstaller;

}  // namespace

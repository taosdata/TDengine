/*
 * Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "executorInt.h"
#include "querytask.h"
#include "subqcacheInt.h"
#include "tdatablock.h"
#include "thash.h"
#include "ttime.h"

namespace {
const std::chrono::seconds kDeadline(5);
const int32_t kColumns = 2;
const int32_t kLeader = 0;
const int32_t kSmallBudget = 4096;
const int32_t kWideStringBytes = 4096;

struct Transport {
  std::mutex lock;
  std::condition_variable changed;
  std::deque<SMsgSendInfo*> requests;
  std::vector<uint64_t> blocks;
  int waiting = 0;
  int recovered = 0;
  int refused = 0;
  bool failBefore = false;
  bool failSend = false;
  bool releaseSend = false;

  static int32_t send(void* handle, SEpSet*, int64_t*, SMsgSendInfo* info) {
    Transport* self = static_cast<Transport*>(handle);
    SResFetchReq req = {};
    EXPECT_EQ(0, tDeserializeSResFetchReq(info->msgInfo.pData, info->msgInfo.len, &req));
    std::unique_lock<std::mutex> guard(self->lock);
    self->blocks.push_back(req.blockIdx);
    if (self->failSend) {
      self->changed.notify_all();
      self->changed.wait_for(guard, kDeadline, [self] { return self->releaseSend; });
      destroySendMsgInfo(info);
      return TSDB_CODE_RPC_NETWORK_UNAVAIL;
    }
    self->requests.push_back(info);
    self->changed.notify_all();
    return 0;
  }

  static int32_t before(void* pool) {
    Transport* self = static_cast<Transport*>(pool);
    std::lock_guard<std::mutex> guard(self->lock);
    if (self->failBefore) {
      ++self->refused;
      return TSDB_CODE_OUT_OF_MEMORY;
    }
    ++self->waiting;
    self->changed.notify_all();
    return 0;
  }

  static int32_t after(void* pool) {
    Transport* self = static_cast<Transport*>(pool);
    std::lock_guard<std::mutex> guard(self->lock);
    ++self->recovered;
    return 0;
  }

  bool waitFor(int waiters, size_t sends = 1) {
    std::unique_lock<std::mutex> guard(lock);
    return changed.wait_for(guard, kDeadline, [&] { return waiting >= waiters && blocks.size() >= sends; });
  }
};

void makeResponse(int cols, int rows, bool done, SDataBuf* out, int8_t type) {
  SSDataBlock* raw = nullptr;
  ASSERT_EQ(0, createDataBlock(&raw));
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> block(raw, blockDataDestroy);
  for (int i = 0; i < cols; ++i) {
    int32_t bytes = type == TSDB_DATA_TYPE_VARCHAR ? kWideStringBytes : tDataTypes[type].bytes;
    SColumnInfoData col = createColumnInfoData(type, bytes, i + 1);
    col.info.precision = TSDB_TIME_PRECISION_MILLI;
    ASSERT_EQ(0, blockDataAppendColInfo(raw, &col));
  }
  if (rows) ASSERT_EQ(0, blockDataEnsureCapacity(raw, rows));
  for (int col = 0; col < cols; ++col) {
    auto* data = static_cast<SColumnInfoData*>(taosArrayGet(raw->pDataBlock, col));
    for (int32_t row = 0; row < rows; ++row) {
      if (type == TSDB_DATA_TYPE_VARCHAR) {
        std::vector<char> value(kWideStringBytes, static_cast<char>('a' + row));
        varDataSetLen(value.data(), kWideStringBytes - VARSTR_HEADER_SIZE);
        ASSERT_EQ(0, colDataSetVal(data, row, value.data(), false));
      } else if (type == TSDB_DATA_TYPE_TIMESTAMP) {
        int64_t millis = 1000 + row;
        colDataSetInt64(data, row, &millis);
      } else {
        colDataSetInt32(data, row, &row);
      }
    }
  }
  raw->info.rows = rows;
  int32_t size = rows ? blockGetInternalEncodeSize(raw) : 0;
  ASSERT_GE(size, 0);
  int32_t payload = rows ? 2 * INT_BYTES + size : 0;
  out->len = sizeof(SRetrieveTableRsp) + payload;
  auto* rsp = static_cast<SRetrieveTableRsp*>(taosMemoryCalloc(1, out->len));
  ASSERT_NE(nullptr, rsp);
  out->pData = rsp;
  rsp->numOfRows = htobe64(rows);
  rsp->numOfCols = htonl(cols);
  rsp->numOfBlocks = htonl(rows ? 1 : 0);
  rsp->completed = done;
  rsp->compLen = htonl(payload);
  rsp->payloadLen = htonl(payload);
  if (rows) {
    memcpy(rsp->data, &size, INT_BYTES);
    memcpy(rsp->data + INT_BYTES, &size, INT_BYTES);
    ASSERT_EQ(size, blockEncodeInternal(raw, rsp->data + 2 * INT_BYTES, size, cols));
  }
}

struct Consumer {
  SExecTaskInfo task = {};
  SQueryAutoQWorkerPoolCB cb = {};
  STaskSubJobCtx* ctx = nullptr;
  SSubQQueryScope* scope = nullptr;
  SRemoteValueListNode list = {};
  SRemoteTableNode table = {};
  std::thread thread;
  int32_t result = TSDB_CODE_FAILED;

  void init(SSubQResultCache* cache, Transport* transport, bool attach, uint64_t taskId) {
    if (attach) ASSERT_EQ(0, qSubQCacheAttachQueryScope(cache, 10, 20, &scope));
    cb.pPool = transport;
    cb.beforeBlocking = Transport::before;
    cb.afterRecoverFromBlocking = Transport::after;
    task.pWorkerCb = &cb;
    ctx = static_cast<STaskSubJobCtx*>(taosMemoryCalloc(1, sizeof(*ctx)));
    ASSERT_NE(nullptr, ctx);
    ctx->pTaskInfo = &task;
    ctx->taskId = taskId;
    ctx->queryId = 10;
    ctx->idStr = const_cast<char*>("subq-cache-test");
    ctx->rpcHandle = transport;
    ctx->pSubQCache = cache;
    ctx->pSubQScope = scope;
    ctx->subCacheEntries = taosArrayInit_s(POINTER_BYTES, 1);
    ctx->subResNodes = taosArrayInit_s(POINTER_BYTES, 1);
    ctx->subResCache = taosArrayInit_s(POINTER_BYTES, 1);
    ctx->subEndPoints = taosArrayInit_s(POINTER_BYTES, 1);
    ASSERT_TRUE(ctx->subCacheEntries && ctx->subResNodes && ctx->subResCache && ctx->subEndPoints);
    ASSERT_EQ(0, tsem_init(&ctx->ready, 0, 0));
    auto* source = static_cast<SDownstreamSourceNode*>(taosMemoryCalloc(1, sizeof(SDownstreamSourceNode)));
    ASSERT_NE(nullptr, source);
    source->type = QUERY_NODE_DOWNSTREAM_SOURCE;
    source->taskId = 22;
    source->fetchMsgType = TDMT_SCH_FETCH;
    taosArraySet(ctx->subEndPoints, 0, &source);
    list.node.type = QUERY_NODE_REMOTE_VALUE_LIST;
    list.node.resType.type = TSDB_DATA_TYPE_INT;
    list.node.resType.bytes = sizeof(int32_t);
    list.targetType = TSDB_DATA_TYPE_INT;
    list.flag = VALUELIST_FLAG_VAL_UNSET;
    table.type = QUERY_NODE_REMOTE_TABLE;
    table.resCols = kColumns;
    table.flag = REMOTE_TABLE_FLAG_VAL_UNSET;
  }

  void start(bool asTable = false) {
    SNode* node = asTable ? reinterpret_cast<SNode*>(&table) : reinterpret_cast<SNode*>(&list);
    thread = std::thread([this, node] { result = qFetchRemoteNode(ctx, 0, node); });
  }

  void kill() {
    atomic_store_32(&task.code, TSDB_CODE_TSC_QUERY_CANCELLED);
    EXPECT_EQ(0, tsem_post(&ctx->ready));
  }

  void join() { if (thread.joinable()) thread.join(); }

  ~Consumer() {
    join();
    destroySubJobCtx(ctx);
    qSubQCacheDetachQueryScope(scope);
  }
};

class SubqCacheTest : public ::testing::Test {
 protected:
  SSubQResultCache* cache = nullptr;
  Transport transport;
  std::vector<std::unique_ptr<Consumer>> tasks;

  void SetUp() override {
    ASSERT_EQ(0, qSubQCacheCreate(0, &cache));
    qSubQCacheTestSetSendHook(Transport::send);
  }

  void TearDown() override {
    qSubQCacheClose(cache);
    tasks.clear();
    for (auto* info : transport.requests) destroySendMsgInfo(info);
    EXPECT_EQ(0, qSubQCacheTestGetActiveEntries(cache));
    EXPECT_EQ(0, qSubQCacheTestGetScopeSize(cache));
    EXPECT_EQ(transport.waiting, transport.recovered);
    qSubQCacheDestroy(cache);
    qSubQCacheTestSetSendHook(nullptr);
    qSubQCacheTestSetWaitConfig(0, 0);
  }

  Consumer& add(bool attach = true) {
    tasks.emplace_back(new Consumer);
    tasks.back()->init(cache, &transport, attach, tasks.size());
    return *tasks.back();
  }

  void reply(int cols, int rows, bool done, int32_t code = 0, int8_t type = TSDB_DATA_TYPE_INT) {
    SMsgSendInfo* info = nullptr;
    {
      std::unique_lock<std::mutex> guard(transport.lock);
      ASSERT_TRUE(transport.changed.wait_for(guard, kDeadline, [&] { return !transport.requests.empty(); }));
      info = transport.requests.front();
      transport.requests.pop_front();
    }
    SDataBuf msg = {};
    if (!code) makeResponse(cols, rows, done, &msg, type);
    EXPECT_EQ(0, info->fp(info->param, &msg, code));
    destroySendMsgInfo(info);
  }

  void fetchTimestamp(Consumer& t, bool canonical) {
    t.list.node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
    t.list.node.resType.bytes = sizeof(int64_t);
    t.list.node.resType.precision = TSDB_TIME_PRECISION_MILLI;
    t.list.targetType = TSDB_DATA_TYPE_TIMESTAMP;
    t.list.flag = VALUELIST_FLAG_VAL_UNSET | (canonical ? VALUELIST_FLAG_TIMESTAMP_KEY : 0);
    const size_t sends = transport.blocks.size();
    t.start();
    if (!transport.waitFor(0, sends + 1)) {
      t.kill();
      t.join();
      FAIL() << "timestamp key modes unexpectedly shared an entry";
    }
    reply(1, 1, true, 0, TSDB_DATA_TYPE_TIMESTAMP);
    t.join();
    ASSERT_EQ(0, t.result);
    EXPECT_EQ(canonical, (t.list.flag & VALUELIST_FLAG_TIMESTAMP_KEY) != 0);
  }

  void startGroup(int count, bool table = false) {
    for (int i = 0; i < count; ++i) {
      Consumer& task = add();
      if (table && i % 2) task.table.flag |= REMOTE_TABLE_FLAG_EXT_PART_KEYS_MATCH;
      task.start(table);
      if (!i) ASSERT_TRUE(transport.waitFor(1));
    }
    ASSERT_TRUE(transport.waitFor(count));
  }

  SSubQCacheStat stat() const {
    SSubQCacheStat stats = {};
    qSubQCacheTestGetStat(cache, &stats);
    return stats;
  }

  void checkEmpty() {
    EXPECT_EQ(0, qSubQCacheTestGetActiveEntries(cache));
    EXPECT_EQ(0, qSubQCacheTestGetScopeSize(cache));
    EXPECT_EQ(0, qSubQCacheTestGetMapSize(cache));
    EXPECT_EQ(0, qSubQCacheTestGetTotalBytes(cache));
    EXPECT_EQ(0, qSubQCacheTestGetConsumerOnlyBytes(cache));
  }
};

void checkSharedIteration(const std::vector<std::unique_ptr<Consumer>>& tasks) {
  const int kIterations = 64;
  std::atomic<size_t> ready(0);
  std::vector<std::thread> readers;
  std::vector<int> counts(tasks.size(), 0);
  for (size_t i = 0; i < tasks.size(); ++i) {
    readers.emplace_back([&, i] {
      ++ready;
      while (ready.load() != tasks.size()) std::this_thread::yield();
      auto* hash = tasks[i]->list.pHashFilter;
      for (int round = 0; round < kIterations; ++round) {
        void* item = nullptr;
        while ((item = taosHashIterate(hash, item)) != nullptr) ++counts[i];
      }
    });
  }
  for (auto& reader : readers) reader.join();
  const int expected = kIterations * taosHashGetSize(tasks.front()->list.pHashFilter);
  for (int count : counts) EXPECT_EQ(expected, count);
}

TEST_F(SubqCacheTest, SingleFlightValueListConcurrentCoalesce) {
  startGroup(16);
  reply(1, 1, false);
  reply(1, 2, false);
  reply(1, 3, true);
  for (auto& t : tasks) {
    t->join();
    ASSERT_EQ(0, t->result);
    EXPECT_FALSE(t->list.hashAllocated);
    EXPECT_EQ(tasks.front()->list.pHashFilter, t->list.pHashFilter);
    ASSERT_NE(nullptr, t->list.pHashFilter);
    EXPECT_EQ(3, taosHashGetSize(t->list.pHashFilter));
    EXPECT_EQ(nullptr, taosArrayGetP(t->ctx->subResCache, 0));
  }
  EXPECT_EQ((std::vector<uint64_t>{0, 1, 2}), transport.blocks);
  EXPECT_EQ(1, stat().missFetch);
  EXPECT_EQ(15, stat().hitCoalesced);
  checkSharedIteration(tasks);
}

TEST_F(SubqCacheTest, SingleFlightRemoteTableConcurrentCoalesce) {
  startGroup(8, true);
  reply(kColumns, 2, false);
  reply(kColumns, 3, true);
  for (size_t i = 0; i < tasks.size(); ++i) {
    Consumer& t = *tasks[i];
    t.join();
    ASSERT_EQ(0, t.result);
    EXPECT_EQ(tasks.front()->table.pResBlks, t.table.pResBlks);
    EXPECT_EQ(2, taosArrayGetSize(t.table.pResBlks));
    EXPECT_EQ(0, t.table.flag & REMOTE_TABLE_FLAG_RES_ALLOCED);
    EXPECT_EQ(i % 2 != 0, (t.table.flag & REMOTE_TABLE_FLAG_EXT_PART_KEYS_MATCH) != 0);
  }
  EXPECT_EQ((std::vector<uint64_t>{0, 1}), transport.blocks);
  EXPECT_EQ(7, stat().hitCoalesced);
}

TEST_F(SubqCacheTest, ScalarAndSingleRowNodesBypassCache) {
  Consumer& t = add();
  t.ctx->rpcHandle = nullptr;  // Legacy transport rejects it synchronously.
  for (auto type : {QUERY_NODE_REMOTE_VALUE, QUERY_NODE_REMOTE_ROW, QUERY_NODE_REMOTE_ZERO_ROWS}) {
    SNode* node = nullptr;
    ASSERT_EQ(0, nodesMakeNode(type, &node));
    EXPECT_EQ(TSDB_CODE_TSC_INVALID_INPUT, qFetchRemoteNode(t.ctx, 0, node));
    nodesDestroyNode(node);
  }
  SStreamRuntimeInfo rt = {};
  t.task.execModel = OPTR_EXEC_MODEL_STREAM;
  t.task.pStreamRuntimeInfo = &rt;
  t.ctx->isStream = true;
  EXPECT_EQ(TSDB_CODE_TSC_INVALID_INPUT, qFetchRemoteNode(t.ctx, 0, reinterpret_cast<SNode*>(&t.table)));
  EXPECT_EQ(nullptr, qPeekRemoteResult(t.ctx, 0));
  t.ctx->isStream = false;  // Fixture allocated plain endpoint records.
  EXPECT_EQ(0, qSubQCacheTestGetMapSize(cache));
  EXPECT_EQ(0, stat().missFetch);
  EXPECT_TRUE(transport.blocks.empty());
}

TEST_F(SubqCacheTest, LeaderKilledMidFetchFollowersStillSucceed) {
  startGroup(3);
  tasks[kLeader]->kill();
  tasks[kLeader]->join();
  EXPECT_EQ(TSDB_CODE_TSC_QUERY_CANCELLED, tasks[kLeader]->result);
  tasks[kLeader].reset();
  reply(1, 2, false);
  reply(1, 3, true);
  for (size_t i = 1; i < tasks.size(); ++i) {
    tasks[i]->join();
    ASSERT_EQ(0, tasks[i]->result);
    EXPECT_EQ(3, taosHashGetSize(tasks[i]->list.pHashFilter));
  }
  EXPECT_EQ((std::vector<uint64_t>{0, 1}), transport.blocks);
}

TEST_F(SubqCacheTest, AllWaitersKilledEarlyAbort) {
  startGroup(3);
  for (auto& t : tasks) t->kill();
  for (auto& t : tasks) {
    t->join();
    EXPECT_EQ(TSDB_CODE_TSC_QUERY_CANCELLED, t->result);
  }
  reply(1, 1, false);
  EXPECT_EQ(1, stat().abortNoWaiter);
  EXPECT_EQ(0, qSubQCacheTestGetMapSize(cache));
  EXPECT_EQ(0, qSubQCacheTestGetActiveEntries(cache));
  EXPECT_EQ((std::vector<uint64_t>{0}), transport.blocks);
  Consumer& late = add();
  late.start();
  reply(1, 1, true);
  late.join();
  EXPECT_EQ(0, late.result);
  EXPECT_EQ((std::vector<uint64_t>{0, 0}), transport.blocks);
}

TEST_F(SubqCacheTest, NewConsumerArrivingDuringCancellationStillGetsResult) {
  Consumer& first = add();
  first.start();
  ASSERT_TRUE(transport.waitFor(1));
  first.kill();
  first.join();
  ASSERT_EQ(TSDB_CODE_TSC_QUERY_CANCELLED, first.result);

  Consumer& next = add();
  next.start();
  // Depending on scheduling, the arriving task either joins block 1 or requests block 0 anew.
  reply(1, 1, false);
  reply(1, 2, true);
  next.join();
  ASSERT_EQ(0, next.result);
  EXPECT_EQ(2, taosHashGetSize(next.list.pHashFilter));
  ASSERT_EQ(2, transport.blocks.size());
  EXPECT_EQ(transport.blocks[1] == 0 ? 1 : 0, stat().abortNoWaiter);
  EXPECT_LE(transport.blocks[1], 1u);
  tasks.clear();
  checkEmpty();
}

TEST_F(SubqCacheTest, SyncSendFailureWakesFollowersImmediately) {
  transport.failSend = true;
  add().start();
  ASSERT_TRUE(transport.waitFor(0));
  add().start();
  ASSERT_TRUE(transport.waitFor(1));
  {
    std::lock_guard<std::mutex> guard(transport.lock);
    transport.releaseSend = true;
    transport.changed.notify_all();
  }
  for (auto& t : tasks) {
    t->join();
    EXPECT_EQ(TSDB_CODE_RPC_NETWORK_UNAVAIL, t->result);
  }
  EXPECT_EQ(0, qSubQCacheTestGetMapSize(cache));
  transport.failSend = false;
  Consumer& retry = add();
  retry.start();
  reply(1, 1, true);
  retry.join();
  EXPECT_EQ(0, retry.result);
  EXPECT_EQ(2, stat().missFetch);
}

TEST_F(SubqCacheTest, DeterministicErrorCachedTransientErrorEvicted) {
  Consumer& first = add();
  first.start();
  reply(1, 64, false);
  reply(kColumns, 2, true);
  first.join();
  EXPECT_EQ(TSDB_CODE_PAR_INVALID_SCALAR_SUBQ_RES_COLS, first.result);
  Consumer& second = add();
  second.start();
  second.join();
  EXPECT_EQ(first.result, second.result);
  EXPECT_EQ(2, transport.blocks.size());
  second.list.targetType = TSDB_DATA_TYPE_BIGINT;
  second.start();
  reply(1, 0, true, TSDB_CODE_RPC_NETWORK_UNAVAIL);
  second.join();
  EXPECT_EQ(TSDB_CODE_RPC_NETWORK_ERROR, second.result);
  EXPECT_EQ(1, qSubQCacheTestGetMapSize(cache));
  second.start();
  reply(1, 1, true);
  second.join();
  EXPECT_EQ(0, second.result);
  EXPECT_EQ(3, stat().missFetch);

  Consumer& invalid = add();
  invalid.list.node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
  invalid.list.node.resType.bytes = sizeof(int64_t);
  invalid.list.node.resType.precision = TSDB_TIME_PRECISION_NANO + 1;
  invalid.list.targetType = TSDB_DATA_TYPE_TIMESTAMP;
  invalid.list.flag |= VALUELIST_FLAG_TIMESTAMP_KEY;
  invalid.start();
  reply(1, 1, true, 0, TSDB_DATA_TYPE_TIMESTAMP);
  invalid.join();
  EXPECT_EQ(TSDB_CODE_INVALID_PARA, invalid.result);
  tasks.clear();
  checkEmpty();
}

TEST_F(SubqCacheTest, StaggeredBatchReuseAndScopeCleanup) {
  for (int i = 0; i < 4; ++i) add();
  tasks[0]->start();
  tasks[1]->start();
  ASSERT_TRUE(transport.waitFor(2));
  reply(1, 1, true);
  for (int i = 0; i < 2; ++i) {
    tasks[i]->join();
    EXPECT_EQ(0, tasks[i]->result);
    tasks[i].reset();
  }
  EXPECT_EQ(1, qSubQCacheTestGetMapSize(cache));
  EXPECT_GT(qSubQCacheTestGetTotalBytes(cache), 0);
  for (int i = 2; i < 4; ++i) {
    tasks[i]->start();
    tasks[i]->join();
    EXPECT_EQ(0, tasks[i]->result);
    tasks[i].reset();
  }
  EXPECT_EQ(2, stat().hitReady);
  EXPECT_EQ(1, transport.blocks.size());
  EXPECT_GE(static_cast<int64_t>(stat().scopeCleaned), 1);
  checkEmpty();
}

TEST_F(SubqCacheTest, OversizedEntryNoScopeHoldAndBudgetBound) {
  qSubQCacheDestroy(cache);
  ASSERT_EQ(0, qSubQCacheCreate(kSmallBudget, &cache));
  startGroup(2);
  reply(1, 2048, true);
  for (auto& t : tasks) {
    t->join();
    ASSERT_EQ(0, t->result);
    EXPECT_EQ(2048, taosHashGetSize(t->list.pHashFilter));
  }
  EXPECT_EQ(1, qSubQCacheTestGetMapSize(cache));
  EXPECT_EQ(0, qSubQCacheTestGetTotalBytes(cache));
  EXPECT_EQ(0, stat().evictLarge);
  const int64_t bytes = qSubQCacheTestGetConsumerOnlyBytes(cache);
  EXPECT_GT(bytes, kSmallBudget);

  // A miss must fail quickly instead of waiting for a second, unscripted RPC.
  qSubQCacheTestSetWaitConfig(20, 2);
  Consumer& late = add();
  EXPECT_EQ(0, qFetchRemoteNode(late.ctx, 0, reinterpret_cast<SNode*>(&late.list)));
  EXPECT_EQ(tasks.front()->list.pHashFilter, late.list.pHashFilter);
  EXPECT_EQ((std::vector<uint64_t>{0}), transport.blocks);
  EXPECT_EQ(1, stat().missFetch);
  EXPECT_EQ(1, stat().hitReady);

  add();  // Keep the scope alive past the last consumer.
  tasks[0].reset();
  tasks[1].reset();
  EXPECT_EQ(1, qSubQCacheTestGetMapSize(cache));
  EXPECT_EQ(1, qSubQCacheTestGetActiveEntries(cache));
  EXPECT_EQ(bytes, qSubQCacheTestGetConsumerOnlyBytes(cache));
  tasks[2].reset();
  EXPECT_EQ(0, qSubQCacheTestGetConsumerOnlyBytes(cache));
  EXPECT_EQ(1, qSubQCacheTestGetScopeSize(cache));
  EXPECT_EQ(0, qSubQCacheTestGetMapSize(cache));
  EXPECT_EQ(0, qSubQCacheTestGetActiveEntries(cache));
  EXPECT_EQ(1, stat().evictLarge);
  tasks.clear();
  checkEmpty();
}

TEST_F(SubqCacheTest, OversizedResultAfterCancellationIsEvictedAtPublication) {
  qSubQCacheDestroy(cache);
  ASSERT_EQ(0, qSubQCacheCreate(kSmallBudget, &cache));
  Consumer& cancelled = add();
  cancelled.start();
  ASSERT_TRUE(transport.waitFor(1));
  cancelled.kill();
  cancelled.join();
  ASSERT_EQ(TSDB_CODE_TSC_QUERY_CANCELLED, cancelled.result);
  reply(1, 2048, true);
  EXPECT_EQ(0, qSubQCacheTestGetConsumerOnlyBytes(cache));
  EXPECT_EQ(0, qSubQCacheTestGetMapSize(cache));
  EXPECT_EQ(1, stat().evictLarge);
  tasks.clear();
  checkEmpty();
}

TEST_F(SubqCacheTest, FullScopeBudgetStillSharesActiveResults) {
  // Calibrate for platform-dependent allocation sizes. Two equal results fit exactly.
  Consumer& sample = add();
  sample.start();
  reply(1, 1, true);
  sample.join();
  ASSERT_EQ(0, sample.result);
  const int64_t bytes = qSubQCacheTestGetTotalBytes(cache);
  ASSERT_GT(bytes, 0);
  tasks.clear();
  qSubQCacheDestroy(cache);
  ASSERT_EQ(0, qSubQCacheCreate(2 * bytes, &cache));

  // Leave the third producer at its default ID so the late consumer looks it up.
  for (int i = 0; i < 3; ++i) {
    Consumer& t = add();
    auto* source = static_cast<SDownstreamSourceNode*>(taosArrayGetP(t.ctx->subEndPoints, 0));
    source->taskId += 2 - i;
    t.start();
    reply(1, 1, true);
    t.join();
    ASSERT_EQ(0, t.result);
  }
  EXPECT_EQ(2 * bytes, qSubQCacheTestGetTotalBytes(cache));
  EXPECT_EQ(bytes, qSubQCacheTestGetConsumerOnlyBytes(cache));
  Consumer& late = add();
  auto* node = reinterpret_cast<const SRemoteValueListNode*>(qPeekRemoteResult(late.ctx, 0));
  ASSERT_NE(nullptr, node);
  EXPECT_EQ(tasks[2]->list.pHashFilter, node->pHashFilter);
  tasks[2].reset();
  EXPECT_EQ(3, qSubQCacheTestGetMapSize(cache));
  tasks.pop_back();
  EXPECT_EQ(2, qSubQCacheTestGetMapSize(cache));
  EXPECT_EQ(2 * bytes, qSubQCacheTestGetTotalBytes(cache));
  EXPECT_EQ(0, qSubQCacheTestGetConsumerOnlyBytes(cache));
  EXPECT_EQ(1, stat().evictLarge);
  tasks.clear();
  checkEmpty();
}

TEST_F(SubqCacheTest, WideKeysAreChargedAndOversizedResultsRemainBound) {
  qSubQCacheDestroy(cache);
  ASSERT_EQ(0, qSubQCacheCreate(4 * kWideStringBytes, &cache));
  Consumer& t = add();
  t.start();
  reply(1, 1, true);
  t.join();
  ASSERT_EQ(0, t.result);
  const int64_t firstBytes = qSubQCacheTestGetTotalBytes(cache);
  ASSERT_GT(firstBytes, 0);

  t.list.node.resType.type = t.list.targetType = TSDB_DATA_TYPE_VARCHAR;
  t.list.node.resType.bytes = kWideStringBytes;
  t.start();
  reply(1, 3, true, 0, TSDB_DATA_TYPE_VARCHAR);
  t.join();
  ASSERT_EQ(0, t.result);
  EXPECT_EQ(2, qSubQCacheTestGetMapSize(cache));
  EXPECT_EQ(firstBytes, qSubQCacheTestGetTotalBytes(cache));
  EXPECT_GT(qSubQCacheTestGetConsumerOnlyBytes(cache), 2 * kWideStringBytes);
  EXPECT_EQ(0, stat().evictLarge);
  auto* hash = t.list.pHashFilter;
  ASSERT_EQ(3, taosHashGetSize(hash));

  qSubQCacheTestSetWaitConfig(20, 2);
  EXPECT_EQ(0, qFetchRemoteNode(t.ctx, 0, reinterpret_cast<SNode*>(&t.list)));
  EXPECT_EQ(hash, t.list.pHashFilter);
  EXPECT_EQ(2, transport.blocks.size());
  EXPECT_EQ(1, taosArrayGetSize(t.ctx->extraCacheEntries));
  t.kill();
  EXPECT_EQ(TSDB_CODE_TSC_QUERY_CANCELLED, qFetchRemoteNode(t.ctx, 0, reinterpret_cast<SNode*>(&t.list)));
  // The primary slot must also honor cancellation.
  t.list.node.resType.type = t.list.targetType = TSDB_DATA_TYPE_INT;
  t.list.node.resType.bytes = sizeof(int32_t);
  EXPECT_EQ(TSDB_CODE_TSC_QUERY_CANCELLED, qFetchRemoteNode(t.ctx, 0, reinterpret_cast<SNode*>(&t.list)));
  qSubQCacheClose(cache);
  EXPECT_EQ(0, qSubQCacheTestGetTotalBytes(cache));
  EXPECT_EQ(0, qSubQCacheTestGetConsumerOnlyBytes(cache));
  EXPECT_EQ(3, taosHashGetSize(hash));
  tasks.clear();
  checkEmpty();
}

TEST_F(SubqCacheTest, NoScopeFallbackImmediateCleanup) {
  Consumer& first = add(false);
  first.start();
  add(false).start();
  ASSERT_TRUE(transport.waitFor(2));
  reply(1, 1, true);
  for (auto& t : tasks) {
    t->join();
    EXPECT_EQ(0, t->result);
  }
  tasks.pop_back();
  EXPECT_EQ(0, qSubQCacheTestGetTotalBytes(cache));
  EXPECT_GT(qSubQCacheTestGetConsumerOnlyBytes(cache), 0);
  EXPECT_EQ(1, qSubQCacheTestGetMapSize(cache));
  tasks.clear();
  checkEmpty();
}

TEST_F(SubqCacheTest, SameSubQIdxDifferentTargetTypesAndTimestampKey) {
  Consumer& t = add();
  t.start();
  reply(1, 1, true);
  t.join();
  ASSERT_EQ(0, t.result);
  auto* first = t.list.pHashFilter;
  t.list.targetType = TSDB_DATA_TYPE_BIGINT;
  t.start();
  reply(1, 2, true);
  t.join();
  ASSERT_EQ(0, t.result);
  EXPECT_NE(first, t.list.pHashFilter);
  EXPECT_EQ(1, taosHashGetSize(first));
  EXPECT_EQ(2, taosHashGetSize(t.list.pHashFilter));
  t.start();
  t.join();
  EXPECT_EQ(0, t.result);
  EXPECT_EQ(1, taosArrayGetSize(t.ctx->extraCacheEntries));
  EXPECT_EQ(2, stat().missFetch);
  ASSERT_NO_FATAL_FAILURE(fetchTimestamp(t, true));
  STimestampKey key = {};
  ASSERT_EQ(0, makeTimestampKey(1000000, TSDB_TIME_PRECISION_MICRO, &key));
  auto* canonical = t.list.pHashFilter;
  EXPECT_NE(nullptr, taosHashGet(canonical, &key, sizeof(key)));
  ASSERT_EQ(0, makeTimestampKey(1000001, TSDB_TIME_PRECISION_MICRO, &key));
  EXPECT_EQ(nullptr, taosHashGet(canonical, &key, sizeof(key)));
  ASSERT_NO_FATAL_FAILURE(fetchTimestamp(t, false));
  int64_t millis = 1000;
  EXPECT_NE(canonical, t.list.pHashFilter);
  EXPECT_NE(nullptr, taosHashGet(t.list.pHashFilter, &millis, sizeof(millis)));
  EXPECT_EQ(4, stat().missFetch);
  tasks.clear();
  checkEmpty();
}

TEST_F(SubqCacheTest, PeekPrewarmUniqueVsAmbiguous) {
  Consumer& first = add();
  first.start();
  reply(1, 1, true);
  first.join();
  ASSERT_EQ(0, first.result);
  Consumer& early = add();
  auto* node = reinterpret_cast<const SRemoteValueListNode*>(qPeekRemoteResult(early.ctx, 0));
  ASSERT_NE(nullptr, node);
  EXPECT_EQ(first.list.pHashFilter, node->pHashFilter);
  EXPECT_NE(nullptr, taosArrayGetP(early.ctx->subCacheEntries, 0));
  EXPECT_EQ(1, stat().peekHit);
  first.list.targetType = TSDB_DATA_TYPE_BIGINT;
  first.start();
  reply(1, 1, true);
  first.join();
  ASSERT_EQ(0, first.result);
  Consumer& ambiguous = add();
  EXPECT_EQ(nullptr, qPeekRemoteResult(ambiguous.ctx, 0));
  EXPECT_EQ(nullptr, taosArrayGetP(ambiguous.ctx->subCacheEntries, 0));
  tasks.clear();
  checkEmpty();
  Consumer& timestamp = add();
  ASSERT_NO_FATAL_FAILURE(fetchTimestamp(timestamp, false));
  ASSERT_NO_FATAL_FAILURE(fetchTimestamp(timestamp, true));
  Consumer& bothModes = add();
  EXPECT_EQ(nullptr, qPeekRemoteResult(bothModes.ctx, 0));
  EXPECT_EQ(nullptr, taosArrayGetP(bothModes.ctx->subCacheEntries, 0));
}

TEST_F(SubqCacheTest, WaitTimeoutUnlinksWaiterSafely) {
  qSubQCacheTestSetWaitConfig(20, 3);
  Consumer& t = add();
  t.start();
  t.join();
  EXPECT_EQ(TSDB_CODE_TIMEOUT_ERROR, t.result);
  tasks.clear();
  reply(1, 1, true);
  checkEmpty();
  transport.failBefore = true;
  Consumer& refused = add();
  refused.start();
  refused.join();
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, refused.result);
  EXPECT_EQ(1, transport.refused);
  EXPECT_EQ(1, transport.waiting);
  EXPECT_EQ(1, transport.recovered);
  tasks.clear();
  reply(1, 1, true);
  checkEmpty();
}

TEST_F(SubqCacheTest, CloseAndDestroyWithInFlightRequests) {
  startGroup(2);
  qSubQCacheClose(cache);
  for (auto& t : tasks) {
    t->join();
    EXPECT_EQ(TSDB_CODE_APP_IS_STOPPING, t->result);
  }
  tasks.clear();
  EXPECT_EQ(1, qSubQCacheTestGetActiveEntries(cache));
  reply(1, 1, true);
  checkEmpty();
}
}  // namespace

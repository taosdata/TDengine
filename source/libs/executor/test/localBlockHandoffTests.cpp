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

/*
 * Contract tests for local block handoff.
 *
 * The invariant under test, from include/libs/executor/blockHandoff.h:
 *
 *   Once an operator hands its output block to a consumer it must never read, write, clean or
 *   free that block again -- and the block it writes into next must be a different object.
 *
 * These tests drive the refill hooks and the task-level block pool directly, so they do not
 * need a live vnode. Where an operator constructor is exercised (project, sort), it is fed by a
 * fake downstream that publishes blocks it owns, which is enough to make getNext produce real
 * output.
 */

#include <gtest/gtest.h>

#include <cctype>
#include <climits>
#include <cstring>
#include <new>
#include <string>
#include <utility>
#include <vector>

#include "blockHandoff.h"
#include "executor.h"
#include "executorInt.h"
#include "functionMgt.h"
#include "nodes.h"
#include "operator.h"
#include "os.h"
#include "querynodes.h"
#include "querytask.h"
#include "tdatablock.h"

namespace {

constexpr int64_t kInputBlockId = 7001;
constexpr int64_t kOutputBlockId = 7002;

// ---------------------------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------------------------

int32_t makeTestDesc(const std::vector<std::pair<int8_t, int32_t>>& slots, int64_t blockId,
                     SDataBlockDescNode** ppDesc) {
  SDataBlockDescNode* pDesc = nullptr;
  SSlotDescNode*      pSlot = nullptr;
  int32_t             code = nodesMakeNode(QUERY_NODE_DATABLOCK_DESC, reinterpret_cast<SNode**>(&pDesc));
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  pDesc->dataBlockId = blockId;
  for (int32_t i = 0; i < static_cast<int32_t>(slots.size()); ++i) {
    pDesc->totalRowSize += slots[i].second;
    pDesc->outputRowSize += slots[i].second;
  }

  for (int32_t i = 0; i < static_cast<int32_t>(slots.size()); ++i) {
    code = nodesMakeNode(QUERY_NODE_SLOT_DESC, reinterpret_cast<SNode**>(&pSlot));
    if (code != TSDB_CODE_SUCCESS) {
      goto _error;
    }
    pSlot->slotId = i;
    pSlot->dataType.type = slots[i].first;
    pSlot->dataType.bytes = slots[i].second;
    pSlot->output = true;
    code = nodesListMakeStrictAppend(&pDesc->pSlots, reinterpret_cast<SNode*>(pSlot));
    pSlot = nullptr;
    if (code != TSDB_CODE_SUCCESS) {
      goto _error;
    }
  }

  *ppDesc = pDesc;
  return TSDB_CODE_SUCCESS;

_error:
  nodesDestroyNode(reinterpret_cast<SNode*>(pSlot));
  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
  return code;
}

int32_t makeTestDesc(int8_t type, int32_t bytes, SDataBlockDescNode** ppDesc) {
  return makeTestDesc({{type, bytes}}, kOutputBlockId, ppDesc);
}

// Fills a block with `rows` deterministic int32 rows and returns a checksum of its content.
int32_t fillTestBlock(SSDataBlock* pBlock, int32_t rows, int32_t seed) {
  int32_t code = blockDataEnsureCapacity(pBlock, rows);
  if (code != TSDB_CODE_SUCCESS) {
    return code;
  }
  auto* pCol = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 0));
  if (pCol == nullptr) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  for (int32_t i = 0; i < rows; ++i) {
    int32_t value = seed + i;
    code = colDataSetVal(pCol, i, reinterpret_cast<const char*>(&value), false);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
  }
  pBlock->info.rows = rows;
  return TSDB_CODE_SUCCESS;
}

uint64_t checksumTestBlock(const SSDataBlock* pBlock) {
  uint64_t sum = 0;
  if (pBlock == nullptr) {
    return sum;
  }
  for (int32_t c = 0; c < static_cast<int32_t>(taosArrayGetSize(pBlock->pDataBlock)); ++c) {
    auto* pCol = static_cast<const SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, c));
    if (pCol == nullptr) {
      continue;
    }
    for (int32_t r = 0; r < pBlock->info.rows; ++r) {
      const char* pData = colDataGetData(pCol, r);
      if (pData == nullptr) {
        continue;
      }
      uint64_t v = 0;
      memcpy(&v, pData, TMIN(static_cast<size_t>(pCol->info.bytes), sizeof(v)));
      sum = sum * 1099511628211ULL + v;
    }
  }
  return sum;
}

SPhysiNode* makeTestPhysiNode(ENodeType type, EBlockHandoffMode mode, SDataBlockDescNode* pDesc) {
  SPhysiNode* pNode = nullptr;
  if (nodesMakeNode(type, reinterpret_cast<SNode**>(&pNode)) != TSDB_CODE_SUCCESS) {
    return nullptr;
  }
  pNode->blockHandoff = mode;
  pNode->pOutputDataBlockDesc = pDesc;
  return pNode;
}

// A fake downstream that publishes blocks it owns, one per getNext call. It never registers a
// refill hook: ROWSET_SOURCE is deliberately outside the capability table, so a producer-side
// handoff is only ever tested through the operators under test, not through this helper.
struct HandoffFakeInput {
  std::vector<SSDataBlock*> blocks;
  size_t                    next = 0;
};

int32_t handoffFakeNext(SOperatorInfo* pOperator, SSDataBlock** ppBlock) {
  auto* pInput = static_cast<HandoffFakeInput*>(pOperator->info);
  *ppBlock = nullptr;
  if (pInput->next >= pInput->blocks.size()) {
    return TSDB_CODE_SUCCESS;
  }
  *ppBlock = pInput->blocks[pInput->next++];
  return TSDB_CODE_SUCCESS;
}

void destroyHandoffFakeInput(void* pInfo) {
  auto* pInput = static_cast<HandoffFakeInput*>(pInfo);
  if (pInput == nullptr) {
    return;
  }
  for (SSDataBlock* pBlock : pInput->blocks) {
    blockDataDestroy(pBlock);
  }
  // The struct came from taosMemoryCalloc, which does not run destructors: freeing it directly
  // would drop the vector's heap buffer on the floor. Destroy the member first.
  pInput->blocks.~vector();
  taosMemoryFree(pInput);
}

// Builds a ROWSET_SOURCE-shaped operator that publishes `values.size()` one-column int blocks.
SOperatorInfo* createHandoffFakeInput(SExecTaskInfo* pTaskInfo, const std::vector<int32_t>& values,
                                      HandoffFakeInput** ppInput) {
  auto* pOperator = static_cast<SOperatorInfo*>(taosMemoryCalloc(1, sizeof(SOperatorInfo)));
  auto* pRaw = static_cast<HandoffFakeInput*>(taosMemoryMalloc(sizeof(HandoffFakeInput)));
  if (pOperator == nullptr || pRaw == nullptr) {
    taosMemoryFree(pOperator);
    taosMemoryFree(pRaw);
    return nullptr;
  }
  // taosMemoryMalloc gives raw bytes; the struct holds a std::vector, so it has to be constructed
  // in place or the container's state would be whatever the allocator handed back.
  auto* pInput = new (pRaw) HandoffFakeInput();

  for (int32_t value : values) {
    SDataBlockDescNode* pDesc = nullptr;
    if (makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc) != TSDB_CODE_SUCCESS) {
      destroyHandoffFakeInput(pInput);
      taosMemoryFree(pOperator);
      return nullptr;
    }
    pDesc->dataBlockId = kInputBlockId;
    SSDataBlock* pBlock = createDataBlockFromDescNode(pDesc);
    nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
    if (pBlock == nullptr || fillTestBlock(pBlock, 1, value) != TSDB_CODE_SUCCESS) {
      blockDataDestroy(pBlock);
      destroyHandoffFakeInput(pInput);
      taosMemoryFree(pOperator);
      return nullptr;
    }
    pInput->blocks.push_back(pBlock);
  }

  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, handoffFakeNext, nullptr, destroyHandoffFakeInput,
                                         optrDefaultBufFn, nullptr, optrDefaultGetNextExtFn, nullptr);
  setOperatorInfo(pOperator, "HandoffFakeInput", QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE, false, OP_NOT_OPENED, pInput,
                  pTaskInfo);
  *ppInput = pInput;
  return pOperator;
}

class BlockHandoffTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_EQ(fmFuncMgtInit(), TSDB_CODE_SUCCESS);
    functionMgtInitialized_ = true;
    tstrncpy(previousTempDir_, tsTempDir, sizeof(previousTempDir_));
    previousTempSpace_ = tsTempSpace;
    tempEnvSaved_ = true;
    tstrncpy(tsTempDir, "/tmp", PATH_MAX);
    tsTempSpace.size.avail = 1024 * 1024;
    SStorageAPI storage = {};
    ASSERT_EQ(doCreateTask(1, 1, 1, OPTR_EXEC_MODEL_BATCH, &storage, &pTaskInfo_), TSDB_CODE_SUCCESS);
  }

  void TearDown() override {
    if (pTaskInfo_ != nullptr) {
      doDestroyTask(pTaskInfo_);
      pTaskInfo_ = nullptr;
    }
    if (tempEnvSaved_) {
      tstrncpy(tsTempDir, previousTempDir_, PATH_MAX);
      tsTempSpace = previousTempSpace_;
    }
    if (functionMgtInitialized_) {
      fmFuncMgtDestroy();
    }
  }

  SExecTaskInfo* pTaskInfo_ = nullptr;

 private:
  bool       functionMgtInitialized_ = false;
  bool       tempEnvSaved_ = false;
  char       previousTempDir_[PATH_MAX] = {0};
  SDiskSpace previousTempSpace_ = {};
};

}  // namespace

// =============================================================================================
// The pool
// =============================================================================================
//
// The pool is a single lock-free free list: optrBlockPoolGet pops the head, optrBlockPoolPut
// pushes onto it, and neither looks at the block's layout, capacity or count. There is therefore
// no "acquire with a descriptor" entry point to test -- the two calls are the whole API. What the
// tests below do is mirror the caller (optrRefillBlockCapacity): GET, and if the pool was empty,
// build a fresh block from the descriptor.

namespace {

// Exactly what optrRefillBlockCapacity() does with the pool: take a block, grow it to the caller's
// row capacity, and stamp the descriptor's block id on it.
SSDataBlock* poolAcquireLikeRefill(SOptrBlockPool* pPool, SDataBlockDescNode* pDesc, int32_t capacity) {
  SSDataBlock* pBlock = optrBlockPoolGet(pPool);
  if (pBlock == nullptr) {
    pBlock = createDataBlockFromDescNode(pDesc);
    if (pBlock == nullptr) {
      return nullptr;
    }
  } else {
    pBlock->info.id.blockId = pDesc->dataBlockId;
  }

  if (blockDataEnsureCapacity(pBlock, static_cast<uint32_t>(capacity)) != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    return nullptr;
  }
  return pBlock;
}

// Walks the free list. Single-threaded use only, which is all a test needs.
int32_t poolCount(const SOptrBlockPool* pPool) {
  int32_t n = 0;
  for (SSDataBlock* p = pPool->pFree; p != nullptr; p = p->poolNext) {
    ++n;
  }
  return n;
}

}  // namespace

TEST_F(BlockHandoffTest, PoolAllocatesWhenEmptyAndReusesOnReturn) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);

  EXPECT_EQ(pTaskInfo_->blockPool.pFree, nullptr);

  SSDataBlock* pFirst = poolAcquireLikeRefill(&pTaskInfo_->blockPool, pDesc, 16);
  ASSERT_NE(pFirst, nullptr);
  EXPECT_EQ(poolCount(&pTaskInfo_->blockPool), 0);

  optrBlockPoolPut(&pTaskInfo_->blockPool, pFirst);
  EXPECT_EQ(poolCount(&pTaskInfo_->blockPool), 1);

  SSDataBlock* pSecond = poolAcquireLikeRefill(&pTaskInfo_->blockPool, pDesc, 16);
  EXPECT_EQ(pSecond, pFirst);
  EXPECT_EQ(poolCount(&pTaskInfo_->blockPool), 0);

  blockDataDestroy(pSecond);
  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, PoolDoesNotMatchLayouts) {
  // The pool keys on nothing but the free-list link. It does not inspect the block's columns, so a
  // block built for one output shape comes back out for another. That is safe because the plan,
  // not the pool, guarantees homogeneity: setBlockHandoffTree() forces every child of a TRANSFER
  // root to COPY, so a task's pool only ever holds blocks from that one root operator.
  SDataBlockDescNode* pIntDesc = nullptr;
  SDataBlockDescNode* pBigintDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pIntDesc), TSDB_CODE_SUCCESS);
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_BIGINT, sizeof(int64_t), &pBigintDesc), TSDB_CODE_SUCCESS);

  SSDataBlock* pInt = poolAcquireLikeRefill(&pTaskInfo_->blockPool, pIntDesc, 8);
  ASSERT_NE(pInt, nullptr);
  optrBlockPoolPut(&pTaskInfo_->blockPool, pInt);

  SSDataBlock* pReused = optrBlockPoolGet(&pTaskInfo_->blockPool);
  EXPECT_EQ(pReused, pInt);
  EXPECT_EQ(poolCount(&pTaskInfo_->blockPool), 0);

  blockDataDestroy(pReused);
  nodesDestroyNode(reinterpret_cast<SNode*>(pIntDesc));
  nodesDestroyNode(reinterpret_cast<SNode*>(pBigintDesc));
}

TEST_F(BlockHandoffTest, PoolGrowsAPooledBlockThatIsTooSmall) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);

  SSDataBlock* pSmall = poolAcquireLikeRefill(&pTaskInfo_->blockPool, pDesc, 2);
  ASSERT_NE(pSmall, nullptr);
  EXPECT_EQ(pSmall->info.capacity, 2);
  optrBlockPoolPut(&pTaskInfo_->blockPool, pSmall);

  SSDataBlock* pBigger = poolAcquireLikeRefill(&pTaskInfo_->blockPool, pDesc, 512);
  ASSERT_NE(pBigger, nullptr);
  EXPECT_EQ(pBigger, pSmall);
  EXPECT_GE(pBigger->info.capacity, 512);

  blockDataDestroy(pBigger);
  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, PoolStripsConsumerStateOnReturn) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);

  SSDataBlock* pBlock = poolAcquireLikeRefill(&pTaskInfo_->blockPool, pDesc, 8);
  ASSERT_NE(pBlock, nullptr);
  ASSERT_EQ(fillTestBlock(pBlock, 4, 100), TSDB_CODE_SUCCESS);
  pBlock->info.id.groupId = 42;
  pBlock->info.id.baseGId = 42;
  pBlock->info.version = 7;
  pBlock->info.dataLoad = 1;
  pBlock->info.scanFlag = 1;

  optrBlockPoolPut(&pTaskInfo_->blockPool, pBlock);

  SSDataBlock* pReused = poolAcquireLikeRefill(&pTaskInfo_->blockPool, pDesc, 8);
  ASSERT_NE(pReused, nullptr);
  ASSERT_EQ(pReused, pBlock);
  // A block that comes back from the pool must look freshly allocated: no rows, no group
  // identity, no scan state, and no leftover free-list link.
  EXPECT_EQ(pReused->info.rows, 0);
  EXPECT_EQ(pReused->info.id.groupId, 0);
  EXPECT_EQ(pReused->info.id.baseGId, 0);
  EXPECT_EQ(pReused->info.version, 0);
  EXPECT_EQ(pReused->info.dataLoad, 0);
  EXPECT_EQ(pReused->info.scanFlag, 0);
  EXPECT_EQ(pReused->poolNext, nullptr);

  blockDataDestroy(pReused);
  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, PoolHasNoSizeLimit) {
  // Every block parked stays parked. The list can only grow to the number of blocks actually in
  // flight -- a block is put back only after a consumer is done with it, and every one of those
  // was got or allocated earlier -- so there is nothing to bound and nothing to evict.
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);

  constexpr int32_t kBlocks = 64;
  std::vector<SSDataBlock*> blocks;
  for (int32_t i = 0; i < kBlocks; ++i) {
    SSDataBlock* pBlock = poolAcquireLikeRefill(&pTaskInfo_->blockPool, pDesc, 4);
    ASSERT_NE(pBlock, nullptr);
    blocks.push_back(pBlock);
  }
  for (SSDataBlock* pBlock : blocks) {
    optrBlockPoolPut(&pTaskInfo_->blockPool, pBlock);
  }
  EXPECT_EQ(poolCount(&pTaskInfo_->blockPool), kBlocks);

  // Pop them all back, LIFO: no block was destroyed to make room.
  for (int32_t i = 0; i < kBlocks; ++i) {
    SSDataBlock* pBlock = optrBlockPoolGet(&pTaskInfo_->blockPool);
    ASSERT_NE(pBlock, nullptr);
    EXPECT_EQ(pBlock, blocks[kBlocks - 1 - i]);
    blockDataDestroy(pBlock);
  }
  EXPECT_EQ(pTaskInfo_->blockPool.pFree, nullptr);

  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, PoolReturnWithoutPoolDestroysTheBlock) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);

  SSDataBlock* pBlock = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(pBlock, nullptr);
  // No pool to own it: the block is released here. ASan proves the free happened exactly once.
  optrBlockPoolPut(nullptr, pBlock);

  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, PoolDestroyReleasesEverythingItHolds) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);

  SOptrBlockPool pool;
  optrBlockPoolInit(&pool);
  // Put without any GET in between: the list is the only thing holding these blocks, so if
  // destroy() missed even one, ASan would report the leak.
  for (int32_t i = 0; i < 4; ++i) {
    SSDataBlock* pBlock = createDataBlockFromDescNode(pDesc);
    ASSERT_NE(pBlock, nullptr);
    optrBlockPoolPut(&pool, pBlock);
  }
  EXPECT_EQ(poolCount(&pool), 4);
  optrBlockPoolDestroy(&pool);
  EXPECT_EQ(pool.pFree, nullptr);

  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, PoolCountersSeparateReuseFromAllocation) {
  // These counters are the only thing an end-to-end run can use to tell "the pool works" from
  // "the pool was created and ignored": both look identical from the outside otherwise.
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);

  SOptrBlockPool pool;
  optrBlockPoolInit(&pool);
  EXPECT_EQ(pool.numPuts, 0);
  EXPECT_EQ(pool.numGets, 0);
  EXPECT_EQ(pool.numHits, 0);

  // A GET on an empty pool is a miss: it counts as a get, not a hit. That is what lets
  // gets - hits be read as "rounds that had to allocate".
  EXPECT_EQ(optrBlockPoolGet(&pool), nullptr);
  EXPECT_EQ(pool.numGets, 1);
  EXPECT_EQ(pool.numHits, 0);

  SSDataBlock* pBlock = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(pBlock, nullptr);
  optrBlockPoolPut(&pool, pBlock);
  EXPECT_EQ(pool.numPuts, 1);

  // A GET that finds a block is both a get and a hit.
  SSDataBlock* pBack = optrBlockPoolGet(&pool);
  EXPECT_EQ(pBack, pBlock);
  EXPECT_EQ(pool.numGets, 2);
  EXPECT_EQ(pool.numHits, 1);

  blockDataDestroy(pBack);
  optrBlockPoolDestroy(&pool);
  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, PoolPutWithoutAPoolIsNotCountedAsAReturn) {
  // optrBlockPoolPut(NULL, block) destroys the block; it is not a return to a pool, and no pool
  // exists to have counted it. The distinct path matters because qReturnHandoffBlock takes it
  // when the producer is already gone -- the case where a block legitimately never comes home.
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);

  SSDataBlock* pBlock = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(pBlock, nullptr);
  optrBlockPoolPut(nullptr, pBlock);
  // Nothing to observe on a null pool; the assertion is that the call survives it. The task pool
  // below is untouched by the call, which is the real point.
  EXPECT_EQ(pTaskInfo_->blockPool.numPuts, 0);

  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

// =============================================================================================
// qReturnHandoffBlock
// =============================================================================================

TEST_F(BlockHandoffTest, ReturnHandoffBlockGoesToTheProducingTaskPool) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);

  SSDataBlock* pBlock = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(pBlock, nullptr);
  qReturnHandoffBlock(pTaskInfo_, pBlock);
  EXPECT_EQ(poolCount(&pTaskInfo_->blockPool), 1);

  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, ReturnHandoffBlockWithNoProducerDestroysIt) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);

  SSDataBlock* pBlock = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(pBlock, nullptr);
  // The producer task is gone, so nothing can recycle the block.
  qReturnHandoffBlock(nullptr, pBlock);
  EXPECT_EQ(pTaskInfo_->blockPool.pFree, nullptr);

  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, ReturnHandoffBlockIgnoresNull) {
  qReturnHandoffBlock(pTaskInfo_, nullptr);
  EXPECT_EQ(pTaskInfo_->blockPool.pFree, nullptr);
}

// =============================================================================================
// Self-containment: a transferred block may not depend on memory it does not carry
// =============================================================================================
//
// A copy materializes whatever the producer borrowed, so a block that points outside its own
// buffers still yields a correct result as long as it is copied. Transfers do not: the consumer
// reads the block as-is. The check below is what a test build puts in front of the handoff.

namespace {

// Builds a one-column var-len block with `rows` rows and explicit offsets.
SSDataBlock* makeVarLenBlock(SDataBlockDescNode* pDesc, int32_t rows, const std::vector<int32_t>& offsets) {
  SSDataBlock* pBlock = createDataBlockFromDescNode(pDesc);
  if (pBlock == nullptr || blockDataEnsureCapacity(pBlock, rows) != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    return nullptr;
  }

  auto* pCol = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 0));
  if (pCol == nullptr) {
    blockDataDestroy(pBlock);
    return nullptr;
  }

  // A 64 byte buffer holding one 4 byte var-str payload at offset 0 and another at offset 16.
  int32_t bufferLen = 64;
  char*   pBuf = static_cast<char*>(taosMemoryCalloc(1, bufferLen));
  if (pBuf == nullptr) {
    blockDataDestroy(pBlock);
    return nullptr;
  }
  for (int32_t i = 0; i < 2; ++i) {
    varDataSetLen(pBuf + i * 16, 4);
    memcpy(varDataVal(pBuf + i * 16), "abcd", 4);
  }

  taosMemoryFreeClear(pCol->pData);
  pCol->pData = pBuf;
  pCol->varmeta.allocLen = bufferLen;
  pCol->varmeta.length = 32;

  for (int32_t r = 0; r < rows && r < static_cast<int32_t>(offsets.size()); ++r) {
    pCol->varmeta.offset[r] = offsets[r];
  }
  pBlock->info.rows = rows;
  pBlock->info.dataLoad = 1;
  return pBlock;
}

}  // namespace

TEST_F(BlockHandoffTest, SelfContainedAcceptsBlocksThatCarryTheirOwnData) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_VARCHAR, 20, &pDesc), TSDB_CODE_SUCCESS);

  // Two rows sharing one payload and two pointing at separate payloads are both layouts inside
  // the column's buffer. Neither needs anything from outside the block.
  SSDataBlock* pShared = makeVarLenBlock(pDesc, 2, {0, 0});
  ASSERT_NE(pShared, nullptr);
  EXPECT_EQ(blockDataAssertSelfContained(pShared), TSDB_CODE_SUCCESS);
  blockDataDestroy(pShared);

  SSDataBlock* pSeparate = makeVarLenBlock(pDesc, 2, {0, 16});
  ASSERT_NE(pSeparate, nullptr);
  EXPECT_EQ(blockDataAssertSelfContained(pSeparate), TSDB_CODE_SUCCESS);
  blockDataDestroy(pSeparate);

  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, SelfContainedAcceptsNullRowsAndEmptyBlocks) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_VARCHAR, 20, &pDesc), TSDB_CODE_SUCCESS);

  // A null row carries a negative offset; it names no memory at all, so there is nothing to check.
  SSDataBlock* pWithNull = makeVarLenBlock(pDesc, 2, {-1, 0});
  ASSERT_NE(pWithNull, nullptr);
  EXPECT_EQ(blockDataAssertSelfContained(pWithNull), TSDB_CODE_SUCCESS);
  blockDataDestroy(pWithNull);

  // A zero-row block -- a group-end marker, or just an empty round -- has no row to inspect.
  SSDataBlock* pEmpty = makeVarLenBlock(pDesc, 0, {});
  ASSERT_NE(pEmpty, nullptr);
  EXPECT_EQ(blockDataAssertSelfContained(pEmpty), TSDB_CODE_SUCCESS);
  blockDataDestroy(pEmpty);

  EXPECT_EQ(blockDataAssertSelfContained(nullptr), TSDB_CODE_SUCCESS);
  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, SelfContainedRejectsOffsetsOutsideTheColumnBuffer) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_VARCHAR, 20, &pDesc), TSDB_CODE_SUCCESS);

  // Past the end: a reader following this would read somebody else's memory.
  SSDataBlock* pPastEnd = makeVarLenBlock(pDesc, 1, {128});
  ASSERT_NE(pPastEnd, nullptr);
  EXPECT_EQ(blockDataAssertSelfContained(pPastEnd), TSDB_CODE_INTERNAL_ERROR);
  blockDataDestroy(pPastEnd);

  // Inside the length but with no room left for the 2 byte length header: reading the payload
  // length from here would run past the buffer.
  SSDataBlock* pNoHeader = makeVarLenBlock(pDesc, 1, {31});
  ASSERT_NE(pNoHeader, nullptr);
  EXPECT_EQ(blockDataAssertSelfContained(pNoHeader), TSDB_CODE_INTERNAL_ERROR);
  blockDataDestroy(pNoHeader);

  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, SelfContainedRejectsARowsBlockWithoutOffsets) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_VARCHAR, 20, &pDesc), TSDB_CODE_SUCCESS);

  SSDataBlock* pBlock = makeVarLenBlock(pDesc, 1, {0});
  ASSERT_NE(pBlock, nullptr);
  auto* pCol = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 0));
  ASSERT_NE(pCol, nullptr);
  taosMemoryFreeClear(pCol->varmeta.offset);

  EXPECT_EQ(blockDataAssertSelfContained(pBlock), TSDB_CODE_INTERNAL_ERROR);

  // Restore the array so teardown frees what the destructor expects.
  pCol->varmeta.offset = static_cast<int32_t*>(taosMemoryCalloc(4, sizeof(int32_t)));
  ASSERT_NE(pCol->varmeta.offset, nullptr);
  blockDataDestroy(pBlock);

  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

// =============================================================================================
// Capability verification (never degrade)
// =============================================================================================

TEST_F(BlockHandoffTest, VerifyRejectsUndecidedPlan) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, BLOCK_HANDOFF_UNSET, pDesc);
  ASSERT_NE(pNode, nullptr);

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.name = const_cast<char*>("TestOp");
  op.fpSet = createOperatorFpSet(optrDummyOpenFn, nullptr, nullptr, nullptr, optrDefaultBufFn, nullptr, nullptr,
                                 nullptr);
  EXPECT_EQ(optrVerifyBlockHandoffSupport(&op, pNode), TSDB_CODE_QRY_BLOCK_HANDOFF_INVALID_PLAN);

  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, VerifyRejectsTransferWithoutARefillHook) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.name = const_cast<char*>("TestOp");
  op.fpSet = createOperatorFpSet(optrDummyOpenFn, nullptr, nullptr, nullptr, optrDefaultBufFn, nullptr, nullptr,
                                 nullptr);

  // The default hook is the "unsupported" sentinel, so the plan is rejected at construction time
  // rather than degrading to a copy at runtime.
  ASSERT_EQ(op.fpSet.refillResultFn, optrRefillUnsupported);
  EXPECT_EQ(optrVerifyBlockHandoffSupport(&op, pNode), TSDB_CODE_QRY_BLOCK_HANDOFF_UNSUPPORTED);

  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, VerifyAcceptsCopyWithoutARefillHook) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, BLOCK_HANDOFF_COPY, pDesc);
  ASSERT_NE(pNode, nullptr);

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.name = const_cast<char*>("TestOp");
  op.fpSet = createOperatorFpSet(optrDummyOpenFn, nullptr, nullptr, nullptr, optrDefaultBufFn, nullptr, nullptr,
                                 nullptr);
  EXPECT_EQ(optrVerifyBlockHandoffSupport(&op, pNode), TSDB_CODE_SUCCESS);
  EXPECT_EQ(op.blockHandoff, BLOCK_HANDOFF_COPY);
  EXPECT_FALSE(optrTransfersResult(&op));

  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, VerifyRecordsTransferOnTheOperator) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  SSDataBlock* pField = nullptr;
  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.name = const_cast<char*>("TestOp");
  op.fpSet = createOperatorFpSet(optrDummyOpenFn, nullptr, nullptr, nullptr, optrDefaultBufFn, nullptr, nullptr,
                                 nullptr);
  optrRegisterResField(&op, &pField);

  EXPECT_EQ(optrVerifyBlockHandoffSupport(&op, pNode), TSDB_CODE_SUCCESS);
  EXPECT_EQ(op.blockHandoff, BLOCK_HANDOFF_TRANSFER);
  EXPECT_TRUE(optrTransfersResult(&op));
  EXPECT_TRUE(optrHasRefillResultFn(&op));

  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, UnsupportedSentinelAlwaysFails) {
  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.name = const_cast<char*>("TestOp");
  EXPECT_EQ(optrRefillUnsupported(&op, nullptr), TSDB_CODE_QRY_BLOCK_HANDOFF_UNSUPPORTED);
  EXPECT_EQ(optrRefillUnsupported(nullptr, nullptr), TSDB_CODE_QRY_BLOCK_HANDOFF_UNSUPPORTED);
}

// =============================================================================================
// Field registration and the generic refill hook
// =============================================================================================

TEST_F(BlockHandoffTest, RegisterResFieldInstallsTheGenericHook) {
  SSDataBlock* pField = nullptr;
  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.name = const_cast<char*>("TestOp");
  op.fpSet = createOperatorFpSet(optrDummyOpenFn, nullptr, nullptr, nullptr, optrDefaultBufFn, nullptr, nullptr,
                                 nullptr);
  ASSERT_EQ(op.fpSet.refillResultFn, optrRefillUnsupported);

  optrRegisterResField(&op, &pField);
  EXPECT_EQ(op.pResField, &pField);
  EXPECT_EQ(op.pAltResField, nullptr);
  EXPECT_FALSE(op.detachResField);
  EXPECT_FALSE(op.detachAltResField);
  EXPECT_EQ(op.fpSet.refillResultFn, optrRefillRegisteredRes);

  // Registering the same address twice is a no-op, not a second field.
  optrRegisterResField(&op, &pField);
  EXPECT_EQ(op.pResField, &pField);
  EXPECT_EQ(op.pAltResField, nullptr);
}

TEST_F(BlockHandoffTest, RegisterDetachFieldMarksTheField) {
  SSDataBlock* pNormal = nullptr;
  SSDataBlock* pDetach = nullptr;
  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.name = const_cast<char*>("TestOp");
  op.fpSet = createOperatorFpSet(optrDummyOpenFn, nullptr, nullptr, nullptr, optrDefaultBufFn, nullptr, nullptr,
                                 nullptr);

  optrRegisterResField(&op, &pNormal);
  optrRegisterDetachField(&op, &pDetach);
  EXPECT_EQ(op.pResField, &pNormal);
  EXPECT_EQ(op.pAltResField, &pDetach);
  EXPECT_FALSE(op.detachResField);
  EXPECT_TRUE(op.detachAltResField);

  // Marking an already registered field only flips its flag.
  optrRegisterDetachField(&op, &pNormal);
  EXPECT_EQ(op.pResField, &pNormal);
  EXPECT_EQ(op.pAltResField, &pDetach);
  EXPECT_TRUE(op.detachResField);
  EXPECT_TRUE(op.detachAltResField);
}

TEST_F(BlockHandoffTest, RegisterRefusesAThirdField) {
  // The struct holds exactly two pointers because no operator in the tree publishes more than two
  // output blocks (project: binfo.pRes + pFinalRes; timeslice: pRes + pMergedRes). A third one is
  // a programming error: it is reported and left untracked, so a TRANSFER on such an operator
  // would surface as an unsupported-handoff failure instead of a silently leaked block.
  SSDataBlock* pFirst = nullptr;
  SSDataBlock* pSecond = nullptr;
  SSDataBlock* pThird = nullptr;
  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.name = const_cast<char*>("TestOp");
  op.fpSet = createOperatorFpSet(optrDummyOpenFn, nullptr, nullptr, nullptr, optrDefaultBufFn, nullptr, nullptr,
                                 nullptr);

  optrRegisterResField(&op, &pFirst);
  optrRegisterResField(&op, &pSecond);
  optrRegisterResField(&op, &pThird);
  EXPECT_EQ(op.pResField, &pFirst);
  EXPECT_EQ(op.pAltResField, &pSecond);
}

TEST_F(BlockHandoffTest, ScannedBlockRefillBindsTheProtoLayout) {
  // The replacement must be built from the never-published template, not from the handed-off
  // block: it has the template's exact column shape and nothing else.
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc({{TSDB_DATA_TYPE_INT, sizeof(int32_t)}, {TSDB_DATA_TYPE_BIGINT, sizeof(int64_t)}},
                         kOutputBlockId, &pDesc),
            TSDB_CODE_SUCCESS);

  STableScanInfo info = {};
  info.pResBlock = createDataBlockFromDescNode(pDesc);
  info.pResProto = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(info.pResBlock, nullptr);
  ASSERT_NE(info.pResProto, nullptr);
  ASSERT_EQ(taosArrayGetSize(info.pResProto->pDataBlock), 2u);

  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);
  pDesc = nullptr;  // owned by the node

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.pPhyNode = pNode;
  op.info = &info;
  op.name = const_cast<char*>("TableScan");
  op.handoffCapacity = 32;

  SSDataBlock* pOld = info.pResBlock;
  ASSERT_EQ(optrRefillTableScanRes(&op, pOld), TSDB_CODE_SUCCESS);
  ASSERT_NE(info.pResBlock, nullptr);
  ASSERT_EQ(taosArrayGetSize(info.pResBlock->pDataBlock), 2u);
  EXPECT_EQ(static_cast<SColumnInfoData*>(taosArrayGet(info.pResBlock->pDataBlock, 1))->info.type,
            TSDB_DATA_TYPE_BIGINT);
  EXPECT_GE(info.pResBlock->info.capacity, 32u);

  blockDataDestroy(pOld);
  blockDataDestroy(info.pResBlock);
  blockDataDestroy(info.pResProto);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, RefillLeavesFieldsHoldingOtherBlocksAlone) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  SSDataBlock* pHandedOff = createDataBlockFromDescNode(pDesc);
  SSDataBlock* pScratch = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(pHandedOff, nullptr);
  ASSERT_NE(pScratch, nullptr);

  SSDataBlock* pRes = pScratch;
  SSDataBlock* pOther = pHandedOff;
  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.pPhyNode = pNode;
  op.pBlockPool = &pTaskInfo_->blockPool;
  op.name = const_cast<char*>("TestOp");
  op.fpSet = createOperatorFpSet(optrDummyOpenFn, nullptr, nullptr, nullptr, optrDefaultBufFn, nullptr, nullptr,
                                 nullptr);
  optrRegisterResField(&op, &pRes);
  optrRegisterResField(&op, &pOther);

  ASSERT_EQ(optrRefillRegisteredRes(&op, pHandedOff), TSDB_CODE_SUCCESS);

  // Only the field that owned the handed-off block is replaced; the other one is the operator's
  // scratch buffer and must survive the handoff untouched.
  EXPECT_EQ(pRes, pScratch);
  ASSERT_NE(pOther, nullptr);
  EXPECT_NE(pOther, pHandedOff);

  blockDataDestroy(pScratch);
  blockDataDestroy(pOther);
  blockDataDestroy(pHandedOff);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, RefillBlockFieldOnlyReplacesTheOwningField) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  SSDataBlock* pHandedOff = createDataBlockFromDescNode(pDesc);
  SSDataBlock* pScratch = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(pHandedOff, nullptr);
  ASSERT_NE(pScratch, nullptr);

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.pPhyNode = pNode;
  op.pBlockPool = &pTaskInfo_->blockPool;
  op.name = const_cast<char*>("TestOp");

  SSDataBlock* pField = pHandedOff;
  ASSERT_EQ(optrRefillBlockField(&op, &pField, pHandedOff), TSDB_CODE_SUCCESS);
  EXPECT_NE(pField, pHandedOff);
  ASSERT_NE(pField, nullptr);
  blockDataDestroy(pField);

  // A field holding some other block is left exactly as it was.
  SSDataBlock* pOther = pScratch;
  ASSERT_EQ(optrRefillBlockField(&op, &pOther, pHandedOff), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pOther, pScratch);

  blockDataDestroy(pScratch);
  blockDataDestroy(pHandedOff);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, RefillBlockFieldDoesNotReplenishAFinishedOperator) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  SSDataBlock* pHandedOff = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(pHandedOff, nullptr);

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.pPhyNode = pNode;
  op.pBlockPool = &pTaskInfo_->blockPool;
  op.name = const_cast<char*>("TestOp");
  op.status = OP_EXEC_DONE;

  SSDataBlock* pField = pHandedOff;
  ASSERT_EQ(optrRefillBlockField(&op, &pField, pHandedOff), TSDB_CODE_SUCCESS);
  // A finished operator will not produce again; allocating for it would only leak.
  EXPECT_EQ(pField, nullptr);
  EXPECT_EQ(poolCount(&pTaskInfo_->blockPool), 0);

  blockDataDestroy(pHandedOff);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, RefillDetachFieldClearsWithoutAllocating) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  SSDataBlock* pHandedOff = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(pHandedOff, nullptr);

  SSDataBlock* pDetach = pHandedOff;
  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.pPhyNode = pNode;
  op.pBlockPool = &pTaskInfo_->blockPool;
  op.name = const_cast<char*>("TestOp");
  optrRegisterDetachField(&op, &pDetach);

  ASSERT_EQ(optrRefillRegisteredRes(&op, pHandedOff), TSDB_CODE_SUCCESS);
  EXPECT_EQ(pDetach, nullptr);
  EXPECT_EQ(poolCount(&pTaskInfo_->blockPool), 0);

  blockDataDestroy(pHandedOff);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, RefillNeedsAnOutputDescriptor) {
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, BLOCK_HANDOFF_TRANSFER, nullptr);
  ASSERT_NE(pNode, nullptr);

  SSDataBlock* pHandedOff = nullptr;
  ASSERT_EQ(createDataBlock(&pHandedOff), TSDB_CODE_SUCCESS);

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.pPhyNode = pNode;
  op.pBlockPool = &pTaskInfo_->blockPool;
  op.name = const_cast<char*>("TestOp");

  SSDataBlock* pField = pHandedOff;
  EXPECT_EQ(optrRefillBlockField(&op, &pField, pHandedOff), TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  // The stale pointer is dropped before the failure: no path may leave the operator pointing at a
  // block the consumer now owns.
  EXPECT_EQ(pField, nullptr);

  blockDataDestroy(pHandedOff);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

// =============================================================================================
// Scanner refill
// =============================================================================================

TEST_F(BlockHandoffTest, TableScanRefillReallocatesAndRebindsTheReader) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  STableScanInfo info = {};
  info.pResBlock = createDataBlockFromDescNode(pDesc);
  info.pResProto = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(info.pResBlock, nullptr);
  ASSERT_NE(info.pResProto, nullptr);
  ASSERT_EQ(fillTestBlock(info.pResBlock, 8, 3), TSDB_CODE_SUCCESS);
  uint64_t before = checksumTestBlock(info.pResBlock);
  SSDataBlock* pOld = info.pResBlock;

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.pPhyNode = pNode;
  op.info = &info;
  op.name = const_cast<char*>("TableScan");
  op.handoffCapacity = 8;

  ASSERT_EQ(optrRefillTableScanRes(&op, pOld), TSDB_CODE_SUCCESS);
  // A scanner cannot simply forget its block: the reader writes through the pointer. The
  // replacement is a new object of the same layout.
  ASSERT_NE(info.pResBlock, nullptr);
  EXPECT_NE(info.pResBlock, pOld);
  EXPECT_EQ(info.pResBlock->info.rows, 0);
  EXPECT_GE(info.pResBlock->info.capacity, 8);
  EXPECT_EQ(info.pResBlock->info.rowSize, pOld->info.rowSize);

  // The handed-off block was not read or modified by the hook.
  EXPECT_EQ(checksumTestBlock(pOld), before);

  blockDataDestroy(pOld);
  blockDataDestroy(info.pResBlock);
  blockDataDestroy(info.pResProto);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, TableScanRefillDetachesTheVirtualTableBlock) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  STableScanInfo info = {};
  SSDataBlock*   pVstb = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(pVstb, nullptr);
  info.pVstbOutputBlock = pVstb;

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.pPhyNode = pNode;
  op.info = &info;
  op.name = const_cast<char*>("TableScan");

  ASSERT_EQ(optrRefillTableScanRes(&op, pVstb), TSDB_CODE_SUCCESS);
  // The next round rebuilds this block from scratch and would destroy whatever the field holds,
  // so the only correct action is to drop the reference.
  EXPECT_EQ(info.pVstbOutputBlock, nullptr);

  blockDataDestroy(pVstb);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, TableScanRefillReallocatesTheGroupEndMarker) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  STableScanInfo info = {};
  SSDataBlock*   pMarker = nullptr;
  ASSERT_EQ(createDataBlock(&pMarker), TSDB_CODE_SUCCESS);
  ASSERT_EQ(qSetMultiGroupEogBlock(pMarker, 55), TSDB_CODE_SUCCESS);
  info.pGroupEndBlock = pMarker;

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.pPhyNode = pNode;
  op.info = &info;
  op.name = const_cast<char*>("TableScan");

  ASSERT_EQ(optrRefillTableScanRes(&op, pMarker), TSDB_CODE_SUCCESS);
  // The marker is reused per group; the consumer owns this one now, so the operator needs its own.
  ASSERT_NE(info.pGroupEndBlock, nullptr);
  EXPECT_NE(info.pGroupEndBlock, pMarker);
  EXPECT_FALSE(qIsMultiGroupEogBlock(info.pGroupEndBlock));

  blockDataDestroy(pMarker);
  blockDataDestroy(info.pGroupEndBlock);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, TableScanRefillRejectsAForeignBlock) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  STableScanInfo info = {};
  info.pResBlock = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(info.pResBlock, nullptr);
  SSDataBlock* pForeign = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(pForeign, nullptr);

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.pPhyNode = pNode;
  op.info = &info;
  op.name = const_cast<char*>("TableScan");

  // A block this scan never published means the protocol was violated somewhere upstream.
  EXPECT_EQ(optrRefillTableScanRes(&op, pForeign), TSDB_CODE_QRY_BLOCK_HANDOFF_PROTOCOL);

  blockDataDestroy(info.pResBlock);
  blockDataDestroy(pForeign);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, TableScanRefillFailsWithoutATemplate) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  STableScanInfo info = {};
  info.pResBlock = createDataBlockFromDescNode(pDesc);  // no pResProto
  ASSERT_NE(info.pResBlock, nullptr);
  SSDataBlock* pOld = info.pResBlock;

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.pPhyNode = pNode;
  op.info = &info;
  op.name = const_cast<char*>("TableScan");

  // Without a never-published template the hook cannot build a replacement without reading the
  // handed-off block, which it must not do. Failing is the only correct answer.
  EXPECT_EQ(optrRefillTableScanRes(&op, pOld), TSDB_CODE_QRY_BLOCK_HANDOFF_UNSUPPORTED);

  blockDataDestroy(pOld);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

TEST_F(BlockHandoffTest, TableMergeScanRefillReallocatesWithoutAReader) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode =
      makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  STableMergeScanInfo info = {};
  info.pResBlock = createDataBlockFromDescNode(pDesc);
  info.pResProto = createDataBlockFromDescNode(pDesc);
  info.pReaderBlock = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(info.pResBlock, nullptr);
  ASSERT_NE(info.pResProto, nullptr);
  ASSERT_NE(info.pReaderBlock, nullptr);
  ASSERT_EQ(fillTestBlock(info.pResBlock, 4, 9), TSDB_CODE_SUCCESS);
  SSDataBlock* pOld = info.pResBlock;
  SSDataBlock* pReader = info.pReaderBlock;
  uint64_t     before = checksumTestBlock(pOld);

  SOperatorInfo op = {};
  op.pTaskInfo = pTaskInfo_;
  op.pPhyNode = pNode;
  op.info = &info;
  op.name = const_cast<char*>("TableMergeScan");
  op.handoffCapacity = 4;

  ASSERT_EQ(optrRefillTableMergeScanRes(&op, pOld), TSDB_CODE_SUCCESS);
  ASSERT_NE(info.pResBlock, nullptr);
  EXPECT_NE(info.pResBlock, pOld);
  EXPECT_EQ(info.pResBlock->info.rows, 0);
  // Internal staging blocks are never published and must not be disturbed.
  EXPECT_EQ(info.pReaderBlock, pReader);
  EXPECT_EQ(checksumTestBlock(pOld), before);

  // A block the merge scan does not publish is not its business.
  EXPECT_EQ(optrRefillTableMergeScanRes(&op, pReader), TSDB_CODE_SUCCESS);

  blockDataDestroy(pOld);
  blockDataDestroy(info.pResBlock);
  blockDataDestroy(info.pResProto);
  blockDataDestroy(info.pReaderBlock);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

// =============================================================================================
// End-to-end contract through a real operator: project
// =============================================================================================

namespace {

// Builds a project operator that copies its single int input column straight through.
struct ProjectFixture {
  SExecTaskInfo*    pTaskInfo = nullptr;
  SOperatorInfo*    pOperator = nullptr;
  HandoffFakeInput* pInput = nullptr;
  SPhysiNode*       pNode = nullptr;

  int32_t init(SExecTaskInfo* pTask, const std::vector<int32_t>& values) {
    SProjectPhysiNode* pProject = nullptr;
    int32_t            code = nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT,
                                            reinterpret_cast<SNode**>(&pProject));
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pNode = reinterpret_cast<SPhysiNode*>(pProject);
    pNode->blockHandoff = BLOCK_HANDOFF_TRANSFER;

    code = makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pNode->pOutputDataBlockDesc);
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pNode->pOutputDataBlockDesc->dataBlockId = kOutputBlockId;

    SColumnNode* pColumn = nullptr;
    STargetNode* pTarget = nullptr;
    code = nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode**>(&pColumn));
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pColumn->node.resType.type = TSDB_DATA_TYPE_INT;
    pColumn->node.resType.bytes = sizeof(int32_t);
    pColumn->dataBlockId = kInputBlockId;
    pColumn->slotId = 0;
    pColumn->colId = 1;
    pColumn->colType = COLUMN_TYPE_COLUMN;

    code = nodesMakeNode(QUERY_NODE_TARGET, reinterpret_cast<SNode**>(&pTarget));
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }
    pTarget->dataBlockId = kOutputBlockId;
    pTarget->slotId = 0;
    pTarget->pExpr = reinterpret_cast<SNode*>(pColumn);
    code = nodesListMakeStrictAppend(&pProject->pProjections, reinterpret_cast<SNode*>(pTarget));
    if (code != TSDB_CODE_SUCCESS) {
      return code;
    }

    SOperatorInfo* pDownstream = createHandoffFakeInput(pTask, values, &pInput);
    if (pDownstream == nullptr) {
      return TSDB_CODE_OUT_OF_MEMORY;
    }
    code = createProjectOperatorInfo(pDownstream, pProject, pTask, &pOperator);
    if (code != TSDB_CODE_SUCCESS) {
      // The constructor consumes the downstream on both success and failure.
      pDownstream = nullptr;
      return code;
    }
    // The tree builder normally does this through optrAdoptPhyNode(); this test builds the
    // operator directly, so mirror it here.
    pOperator->pBlockPool = &pTask->blockPool;
    return optrVerifyBlockHandoffSupport(pOperator, pNode);
  }

  // The block the operator will write its next output into. Project registers binfo.pRes first,
  // so that is the field a plain (non-merging) project hands out.
  SSDataBlock* currentRes() const { return pOperator->pResField != nullptr ? *pOperator->pResField : nullptr; }

  // One handoff round: pull a block and immediately do what qExecTaskOpt does with it.
  int32_t handOff(SSDataBlock** ppBlock) {
    *ppBlock = nullptr;
    int32_t code = pOperator->fpSet.getNextFn(pOperator, ppBlock);
    if (code != TSDB_CODE_SUCCESS || *ppBlock == nullptr) {
      return code;
    }
    pOperator->handoffCapacity = static_cast<int32_t>((*ppBlock)->info.capacity);
    return pOperator->fpSet.refillResultFn(pOperator, *ppBlock);
  }

  void cleanup() {
    destroyOperator(pOperator);
    pOperator = nullptr;
    nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
    pNode = nullptr;
  }
};

}  // namespace

TEST_F(BlockHandoffTest, ProjectRefillProducesADistinctBlockPerHandoff) {
  ProjectFixture fixture;
  ASSERT_EQ(fixture.init(pTaskInfo_, {11, 22, 33}), TSDB_CODE_SUCCESS);

  // 1. Two consecutive getNext calls must hand out different objects.
  SSDataBlock* pFirst = nullptr;
  ASSERT_EQ(fixture.pOperator->fpSet.getNextFn(fixture.pOperator, &pFirst), TSDB_CODE_SUCCESS);
  ASSERT_NE(pFirst, nullptr);
  ASSERT_EQ(pFirst->info.rows, 1);
  uint64_t firstChecksum = checksumTestBlock(pFirst);

  // The refill hook runs right after the handoff, exactly as qExecTaskOpt does it.
  fixture.pOperator->handoffCapacity = static_cast<int32_t>(pFirst->info.capacity);
  ASSERT_EQ(fixture.pOperator->fpSet.refillResultFn(fixture.pOperator, pFirst), TSDB_CODE_SUCCESS);

  // 4. The handed-off block must be untouched by everything that followed.
  EXPECT_EQ(checksumTestBlock(pFirst), firstChecksum);

  SSDataBlock* pSecond = nullptr;
  ASSERT_EQ(fixture.pOperator->fpSet.getNextFn(fixture.pOperator, &pSecond), TSDB_CODE_SUCCESS);
  ASSERT_NE(pSecond, nullptr);
  EXPECT_NE(pSecond, pFirst);
  EXPECT_EQ(pSecond->info.rows, 1);
  EXPECT_EQ(checksumTestBlock(pFirst), firstChecksum);

  fixture.pOperator->handoffCapacity = static_cast<int32_t>(pSecond->info.capacity);
  ASSERT_EQ(fixture.pOperator->fpSet.refillResultFn(fixture.pOperator, pSecond), TSDB_CODE_SUCCESS);

  // 5. Returning a block makes it available again. The refill that replenishes the operator's
  // field is the one that draws from the pool, so the proof is the object identity at the moment
  // of refill -- not at the next getNext, which reuses whatever field the operator holds.
  qReturnHandoffBlock(pTaskInfo_, pFirst);
  EXPECT_EQ(poolCount(&pTaskInfo_->blockPool), 1);

  SSDataBlock* pThird = nullptr;
  ASSERT_EQ(fixture.pOperator->fpSet.getNextFn(fixture.pOperator, &pThird), TSDB_CODE_SUCCESS);
  ASSERT_NE(pThird, nullptr);
  EXPECT_EQ(pThird->info.rows, 1);
  fixture.pOperator->handoffCapacity = static_cast<int32_t>(pThird->info.capacity);
  ASSERT_EQ(fixture.pOperator->fpSet.refillResultFn(fixture.pOperator, pThird), TSDB_CODE_SUCCESS);
  // The operator's field now points at the block the consumer just gave back.
  EXPECT_EQ(poolCount(&pTaskInfo_->blockPool), 0);
  SSDataBlock* pReused = *fixture.pOperator->pResField;
  EXPECT_EQ(pReused, pFirst);

  // Only blocks that were actually handed off may be returned. pReused is the operator's own
  // current result block; returning it would let the pool hand it out while the operator still
  // writes into it, and destroyOperator() would then free it a second time.
  qReturnHandoffBlock(pTaskInfo_, pThird);
  // pSecond is the consumer's too: it was handed over in round 2 and never given back. Nothing in
  // the feature requires this test to return it -- the pool would be destroyed anyway -- but a
  // fixture that leaks would hide a real leak on the next valgrind run.
  qReturnHandoffBlock(pTaskInfo_, pSecond);

  // 6. Teardown must be clean; ASan builds catch a double free or leak here.
  fixture.cleanup();
}

TEST_F(BlockHandoffTest, ProjectRefillExhaustsWithoutLeaking) {
  ProjectFixture fixture;
  ASSERT_EQ(fixture.init(pTaskInfo_, {5}), TSDB_CODE_SUCCESS);

  std::vector<SSDataBlock*> handedOff;
  for (;;) {
    SSDataBlock* pBlock = nullptr;
    ASSERT_EQ(fixture.pOperator->fpSet.getNextFn(fixture.pOperator, &pBlock), TSDB_CODE_SUCCESS);
    if (pBlock == nullptr) {
      break;
    }
    fixture.pOperator->handoffCapacity = static_cast<int32_t>(pBlock->info.capacity);
    ASSERT_EQ(fixture.pOperator->fpSet.refillResultFn(fixture.pOperator, pBlock), TSDB_CODE_SUCCESS);
    handedOff.push_back(pBlock);
  }
  EXPECT_EQ(handedOff.size(), 1u);

  // A refill on an exhausted operator must not allocate: nothing will ever read that block.
  int32_t numFreeBefore = poolCount(&pTaskInfo_->blockPool);
  EXPECT_EQ(fixture.pOperator->fpSet.refillResultFn(fixture.pOperator, nullptr), TSDB_CODE_SUCCESS);
  EXPECT_EQ(poolCount(&pTaskInfo_->blockPool), numFreeBefore);

  for (SSDataBlock* pBlock : handedOff) {
    qReturnHandoffBlock(pTaskInfo_, pBlock);
  }
  fixture.cleanup();
}

TEST_F(BlockHandoffTest, ProjectRefillKeepsConsumerDataStableAcrossRounds) {
  ProjectFixture fixture;
  ASSERT_EQ(fixture.init(pTaskInfo_, {100, 200, 300, 400}), TSDB_CODE_SUCCESS);

  std::vector<SSDataBlock*> handedOff;
  std::vector<uint64_t>     checksums;
  for (int32_t i = 0; i < 4; ++i) {
    SSDataBlock* pBlock = nullptr;
    ASSERT_EQ(fixture.pOperator->fpSet.getNextFn(fixture.pOperator, &pBlock), TSDB_CODE_SUCCESS);
    ASSERT_NE(pBlock, nullptr) << "round " << i;
    handedOff.push_back(pBlock);
    checksums.push_back(checksumTestBlock(pBlock));
    fixture.pOperator->handoffCapacity = static_cast<int32_t>(pBlock->info.capacity);
    ASSERT_EQ(fixture.pOperator->fpSet.refillResultFn(fixture.pOperator, pBlock), TSDB_CODE_SUCCESS);

    // Every earlier block is still exactly as it was when it was handed over.
    for (size_t j = 0; j < handedOff.size(); ++j) {
      ASSERT_EQ(checksumTestBlock(handedOff[j]), checksums[j]) << "block " << j << " after round " << i;
    }
  }

  // Distinct values prove the producer wrote into fresh objects, not into the handed-off ones.
  EXPECT_EQ(checksums[0] != checksums[1], true);
  EXPECT_EQ(checksums[2] != checksums[3], true);

  for (SSDataBlock* pBlock : handedOff) {
    qReturnHandoffBlock(pTaskInfo_, pBlock);
  }
  fixture.cleanup();
}

// =============================================================================================
// qExecTaskOpt with a block sink
// =============================================================================================

namespace {

// Stands in for the dispatcher behind a local block sink. It records every block it is given and
// hands back the pointer, exactly as the real sink does -- the sink owns a transferred block until
// the consumer returns it, so it must never be copied or freed here.
struct BlockSinkSpy {
  std::vector<SSDataBlock*>  blocks;
  std::vector<uint64_t>      checksums;
  int32_t                    rejectAfter = INT32_MAX;  // number of blocks accepted before backpressure
  int32_t                    calls = 0;
};

int32_t blockSinkPut(void* param, SSDataBlock* pBlock, bool* pContinue) {
  auto* pSpy = static_cast<BlockSinkSpy*>(param);
  ++pSpy->calls;
  pSpy->blocks.push_back(pBlock);
  pSpy->checksums.push_back(checksumTestBlock(pBlock));
  *pContinue = pSpy->calls < pSpy->rejectAfter;
  return TSDB_CODE_SUCCESS;
}

}  // namespace

/*
 * A sink that applies backpressure must still leave the operator refilled away from the block it
 * just handed over.
 *
 * The producer hands a block to the sink and only then refills. When the sink refuses more data
 * the round has to stop -- but stopping before the refill leaves the operator pointing at a
 * block the consumer now owns. The next round writes the following rows into that same object and
 * hands the same pointer out again, so the consumer sees rows appear under a block it is still
 * reading and returns the block twice. Both symptoms come from this one ordering, which is why
 * this test checks the identity of what the sink received rather than just the row count.
 */
TEST_F(BlockHandoffTest, ExecTaskOptRefillsBeforeHonouringSinkBackpressure) {
  ProjectFixture fixture;
  ASSERT_EQ(fixture.init(pTaskInfo_, {100, 200, 300, 400}), TSDB_CODE_SUCCESS);

  // qExecTaskOpt reads these off the subplan; the fixture builds operators directly, so supply
  // the minimum it touches.
  SSubplan subplan = {};
  subplan.rowsThreshold = QUERY_EXEC_FETCH_MAX_ROWS;
  pTaskInfo_->pRoot = fixture.pOperator;
  pTaskInfo_->pSubplan = &subplan;

  BlockSinkSpy spy;
  spy.rejectAfter = 2;  // stop the round on the second block

  SArray*       pResList = taosArrayInit(4, POINTER_BYTES);
  ASSERT_NE(pResList, nullptr);
  SLocalFetch local = {};
  local.putBlockFp = blockSinkPut;
  local.putBlockParam = &spy;

  uint64_t useconds = 0;
  bool     hasMore = false;
  ASSERT_EQ(qExecTaskOpt(pTaskInfo_, pResList, &useconds, &hasMore, &local, false), TSDB_CODE_SUCCESS);

  // The sink stopped the round, so the task is not done.
  EXPECT_TRUE(hasMore);
  ASSERT_EQ(spy.blocks.size(), 2u);
  EXPECT_NE(spy.blocks[0], spy.blocks[1]);

  // The operator must not still be holding either handed-off block.
  SSDataBlock** fields[2] = {fixture.pOperator->pResField, fixture.pOperator->pAltResField};
  for (int32_t i = 0; i < 2; ++i) {
    if (fields[i] == nullptr) {
      continue;
    }
    EXPECT_NE(*fields[i], spy.blocks[0]) << "field " << i << " still points at the first handed-off block";
    EXPECT_NE(*fields[i], spy.blocks[1]) << "field " << i << " still points at the second handed-off block";
  }

  // Drive the next round: every block it publishes must be a new object, and every earlier block
  // must still hold the rows it had when it was handed over.
  spy.rejectAfter = INT32_MAX;
  ASSERT_EQ(qExecTaskOpt(pTaskInfo_, pResList, &useconds, &hasMore, &local, false), TSDB_CODE_SUCCESS);

  EXPECT_GT(spy.blocks.size(), 2u);
  for (size_t i = 2; i < spy.blocks.size(); ++i) {
    for (size_t j = 0; j < i; ++j) {
      EXPECT_NE(spy.blocks[i], spy.blocks[j]) << "block " << i << " reuses block " << j;
    }
  }
  for (size_t i = 0; i < spy.blocks.size(); ++i) {
    EXPECT_EQ(checksumTestBlock(spy.blocks[i]), spy.checksums[i]) << "block " << i << " changed after handoff";
  }

  for (SSDataBlock* pBlock : spy.blocks) {
    qReturnHandoffBlock(pTaskInfo_, pBlock);
  }
  taosArrayDestroy(pResList);

  // Detach before cleanup: the fixture destroys the operator, and the task now points at it.
  pTaskInfo_->pRoot = nullptr;
  pTaskInfo_->pSubplan = nullptr;
  fixture.cleanup();
}

namespace {

SQueryPlan* makeSingleNodePlan(SPhysiNode* pNode, bool localBlockExchange, bool execOnChildNode,
                               SSubplan** ppSubplan) {
  SQueryPlan* pPlan = nullptr;
  if (nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN, reinterpret_cast<SNode**>(&pPlan)) != TSDB_CODE_SUCCESS) {
    return nullptr;
  }
  SNodeListNode* pLevel = nullptr;
  SSubplan*      pSubplan = nullptr;
  if (nodesMakeNode(QUERY_NODE_NODE_LIST, reinterpret_cast<SNode**>(&pLevel)) != TSDB_CODE_SUCCESS ||
      nodesMakeNode(QUERY_NODE_PHYSICAL_SUBPLAN, reinterpret_cast<SNode**>(&pSubplan)) != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(reinterpret_cast<SNode*>(pLevel));
    nodesDestroyNode(reinterpret_cast<SNode*>(pPlan));
    return nullptr;
  }

  pSubplan->pNode = pNode;
  pSubplan->localBlockExchange = localBlockExchange;
  pSubplan->execOnChildNode = execOnChildNode;

  if (nodesListMakeStrictAppend(&pLevel->pNodeList, reinterpret_cast<SNode*>(pSubplan)) != TSDB_CODE_SUCCESS ||
      nodesListMakeStrictAppend(&pPlan->pSubplans, reinterpret_cast<SNode*>(pLevel)) != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(reinterpret_cast<SNode*>(pLevel));
    nodesDestroyNode(reinterpret_cast<SNode*>(pPlan));
    return nullptr;
  }

  *ppSubplan = pSubplan;
  return pPlan;
}

}  // namespace

TEST_F(BlockHandoffTest, PlanValidationAcceptsADecidedCopyPlan) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, BLOCK_HANDOFF_COPY, pDesc);
  ASSERT_NE(pNode, nullptr);

  SSubplan*   pSubplan = nullptr;
  SQueryPlan* pPlan = makeSingleNodePlan(pNode, false, false, &pSubplan);
  ASSERT_NE(pPlan, nullptr);

  EXPECT_EQ(qPlanValidateBlockHandoff(pPlan), TSDB_CODE_SUCCESS);
  nodesDestroyNode(reinterpret_cast<SNode*>(pPlan));
}

TEST_F(BlockHandoffTest, PlanValidationRejectsAnUndecidedNode) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, BLOCK_HANDOFF_UNSET, pDesc);
  ASSERT_NE(pNode, nullptr);

  SSubplan*   pSubplan = nullptr;
  SQueryPlan* pPlan = makeSingleNodePlan(pNode, false, false, &pSubplan);
  ASSERT_NE(pPlan, nullptr);

  EXPECT_EQ(qPlanValidateBlockHandoff(pPlan), TSDB_CODE_QRY_BLOCK_HANDOFF_INVALID_PLAN);
  nodesDestroyNode(reinterpret_cast<SNode*>(pPlan));
}

TEST_F(BlockHandoffTest, PlanValidationRejectsTransferOnAnUnsupportedNode) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  // ROWSET_SOURCE is deliberately absent from the capability table: its block belongs to the plan
  // node buffer, not to an operator that could refill it.
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  SSubplan*   pSubplan = nullptr;
  SQueryPlan* pPlan = makeSingleNodePlan(pNode, false, false, &pSubplan);
  ASSERT_NE(pPlan, nullptr);

  EXPECT_EQ(qPlanValidateBlockHandoff(pPlan), TSDB_CODE_QRY_BLOCK_HANDOFF_UNSUPPORTED);
  nodesDestroyNode(reinterpret_cast<SNode*>(pPlan));
}

TEST_F(BlockHandoffTest, PlanValidationRejectsExchangeWithoutPinning) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, BLOCK_HANDOFF_COPY, pDesc);
  ASSERT_NE(pNode, nullptr);
  reinterpret_cast<SExchangePhysiNode*>(pNode)->localBlockExchange = true;

  SSubplan*   pSubplan = nullptr;
  // Handing blocks over while the consumer is free to run somewhere else is a contradiction: the
  // scheduler could not keep the block a pointer.
  SQueryPlan* pPlan = makeSingleNodePlan(pNode, true, false, &pSubplan);
  ASSERT_NE(pPlan, nullptr);

  EXPECT_EQ(qPlanValidateBlockHandoff(pPlan), TSDB_CODE_QRY_BLOCK_HANDOFF_INVALID_PLAN);
  nodesDestroyNode(reinterpret_cast<SNode*>(pPlan));
}

TEST_F(BlockHandoffTest, CapabilityTableMatchesTheRegisteredHooks) {
  // The plan validator and the executor share one capability table. These are the node types the
  // executor constructors actually register a refill hook for; the list must not drift apart.
  const ENodeType supported[] = {
      QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN,          QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN,
      QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN,    QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE,
      QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN,            QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN,
      QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN,     QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN,
      QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN,  QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE,
      QUERY_NODE_PHYSICAL_PLAN_PROJECT,             QUERY_NODE_PHYSICAL_PLAN_HASH_AGG,
      QUERY_NODE_PHYSICAL_PLAN_PARTITION,           QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL,
      QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL,      QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL,
      QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION,       QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE,
      QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT,         QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT,
      QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY,       QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC,
      QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC,     QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC,
      QUERY_NODE_PHYSICAL_PLAN_MERGE,               QUERY_NODE_PHYSICAL_PLAN_SORT,
      QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT,          QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN,
      QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN,          QUERY_NODE_PHYSICAL_PLAN_FILL,
      QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC,       QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC,
  };
  for (ENodeType type : supported) {
    EXPECT_TRUE(qNodeSupportsBlockHandoff(type)) << "missing from capability table: " << nodesNodeName(type);
  }

  // Nodes that deliberately cannot hand a block over.
  const ENodeType unsupported[] = {
      QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE,  QUERY_NODE_PHYSICAL_PLAN_EXCHANGE,
      QUERY_NODE_PHYSICAL_PLAN_DISPATCH,       QUERY_NODE_PHYSICAL_PLAN_INSERT,
      QUERY_NODE_PHYSICAL_PLAN_DELETE,         QUERY_NODE_PHYSICAL_PLAN_QUERY_INSERT,
      QUERY_NODE_PHYSICAL_PLAN_MERGE_JOIN,     QUERY_NODE_PHYSICAL_PLAN_STREAM_SCAN,
      QUERY_NODE_PHYSICAL_PLAN_GROUP_CACHE,    QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL,
  };
  for (ENodeType type : unsupported) {
    EXPECT_FALSE(qNodeSupportsBlockHandoff(type)) << "unexpectedly supported: " << nodesNodeName(type);
  }
}

// ---------------------------------------------------------------------------------------------
// Every type the table admits must be gated the same way at construction time
// ---------------------------------------------------------------------------------------------
//
// The table above says which node types may be planned for transfer. This test says the gate that
// enforces the decision does not special-case any of them: for each type, an operator with no
// refill hook is refused, and the same operator with a registered output field is accepted. A
// type that silently slipped through the gate would hand out blocks nobody refills.
class BlockHandoffGateTest : public BlockHandoffTest, public ::testing::WithParamInterface<ENodeType> {};

TEST_P(BlockHandoffGateTest, GateIsUniformAcrossEverySupportedType) {
  const ENodeType type = GetParam();

  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(type, BLOCK_HANDOFF_TRANSFER, pDesc);
  ASSERT_NE(pNode, nullptr);

  SOperatorInfo bare = {};
  bare.pTaskInfo = pTaskInfo_;
  bare.name = const_cast<char*>("GateProbe");
  bare.operatorType = type;
  bare.fpSet =
      createOperatorFpSet(optrDummyOpenFn, nullptr, nullptr, nullptr, optrDefaultBufFn, nullptr, nullptr, nullptr);

  // No hook registered: the plan's decision cannot be honoured, and there is no fallback.
  EXPECT_EQ(optrVerifyBlockHandoffSupport(&bare, pNode), TSDB_CODE_QRY_BLOCK_HANDOFF_UNSUPPORTED)
      << nodesNodeName(type);

  // Registering an output field is what every supported constructor does; from then on the gate
  // accepts the type and records the decision on the operator.
  SSDataBlock* pRes = createDataBlockFromDescNode(pDesc);
  ASSERT_NE(pRes, nullptr);
  SSDataBlock* pField = pRes;
  optrRegisterResField(&bare, &pField);

  EXPECT_EQ(optrVerifyBlockHandoffSupport(&bare, pNode), TSDB_CODE_SUCCESS) << nodesNodeName(type);
  EXPECT_TRUE(optrTransfersResult(&bare)) << nodesNodeName(type);

  blockDataDestroy(pRes);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

INSTANTIATE_TEST_SUITE_P(
    AllSupportedTypes, BlockHandoffGateTest,
    ::testing::Values(QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, QUERY_NODE_PHYSICAL_PLAN_TABLE_MERGE_SCAN,
                      QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN, QUERY_NODE_PHYSICAL_PLAN_TABLE_COUNT_SCAN_BY_TYPE,
                      QUERY_NODE_PHYSICAL_PLAN_TAG_SCAN, QUERY_NODE_PHYSICAL_PLAN_SYSTABLE_SCAN,
                      QUERY_NODE_PHYSICAL_PLAN_BLOCK_DIST_SCAN, QUERY_NODE_PHYSICAL_PLAN_LAST_ROW_SCAN,
                      QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN, QUERY_NODE_PHYSICAL_PLAN_TAG_REF_SOURCE,
                      QUERY_NODE_PHYSICAL_PLAN_PROJECT, QUERY_NODE_PHYSICAL_PLAN_HASH_AGG,
                      QUERY_NODE_PHYSICAL_PLAN_PARTITION, QUERY_NODE_PHYSICAL_PLAN_HASH_INTERVAL,
                      QUERY_NODE_PHYSICAL_PLAN_MERGE_INTERVAL, QUERY_NODE_PHYSICAL_PLAN_MERGE_ALIGNED_INTERVAL,
                      QUERY_NODE_PHYSICAL_PLAN_MERGE_SESSION, QUERY_NODE_PHYSICAL_PLAN_MERGE_STATE,
                      QUERY_NODE_PHYSICAL_PLAN_MERGE_EVENT, QUERY_NODE_PHYSICAL_PLAN_MERGE_COUNT,
                      QUERY_NODE_PHYSICAL_PLAN_MERGE_ANOMALY, QUERY_NODE_PHYSICAL_PLAN_WINDOW_FUNC,
                      QUERY_NODE_PHYSICAL_PLAN_INDEF_ROWS_FUNC, QUERY_NODE_PHYSICAL_PLAN_INTERP_FUNC,
                      QUERY_NODE_PHYSICAL_PLAN_MERGE, QUERY_NODE_PHYSICAL_PLAN_SORT,
                      QUERY_NODE_PHYSICAL_PLAN_GROUP_SORT, QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN,
                      QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN, QUERY_NODE_PHYSICAL_PLAN_FILL,
                      QUERY_NODE_PHYSICAL_PLAN_FORECAST_FUNC, QUERY_NODE_PHYSICAL_PLAN_ANALYSIS_FUNC),
    [](const ::testing::TestParamInfo<ENodeType>& info) {
      // The enumerator name is stable and unique per type, which is what a test id needs.
      std::string name = nodesNodeName(info.param);
      std::string id;
      for (char c : name) {
        id.push_back((std::isalnum(static_cast<unsigned char>(c)) != 0) ? c : '_');
      }
      // Node names are unique today, but the index keeps the instantiation compiling if two types
      // ever share a display name.
      return id + "_" + std::to_string(info.index);
    });

// =============================================================================================
// Serialization: the decision must survive the plan's trip through JSON and TLV
// =============================================================================================

TEST_F(BlockHandoffTest, BlockHandoffSurvivesJsonAndTlvRoundTrip) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);

  for (EBlockHandoffMode mode : {BLOCK_HANDOFF_COPY, BLOCK_HANDOFF_TRANSFER}) {
    SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, mode, pDesc);
    ASSERT_NE(pNode, nullptr);
    pDesc = nullptr;  // owned by the node now

    char*  pJson = nullptr;
    SNode* pFromJson = nullptr;
    ASSERT_EQ(nodesNodeToString(reinterpret_cast<SNode*>(pNode), false, &pJson, nullptr), TSDB_CODE_SUCCESS);
    ASSERT_NE(pJson, nullptr);
    ASSERT_EQ(nodesStringToNode(pJson, &pFromJson), TSDB_CODE_SUCCESS);
    ASSERT_NE(pFromJson, nullptr);
    EXPECT_EQ(reinterpret_cast<SPhysiNode*>(pFromJson)->blockHandoff, mode) << "mode " << static_cast<int32_t>(mode);
    taosMemoryFree(pJson);
    nodesDestroyNode(pFromJson);

    char*  pMsg = nullptr;
    int32_t len = 0;
    SNode* pFromMsg = nullptr;
    ASSERT_EQ(nodesNodeToMsg(reinterpret_cast<SNode*>(pNode), &pMsg, &len), TSDB_CODE_SUCCESS);
    ASSERT_NE(pMsg, nullptr);
    ASSERT_EQ(nodesMsgToNode(pMsg, len, &pFromMsg), TSDB_CODE_SUCCESS);
    ASSERT_NE(pFromMsg, nullptr);
    EXPECT_EQ(reinterpret_cast<SPhysiNode*>(pFromMsg)->blockHandoff, mode) << "mode " << static_cast<int32_t>(mode);
    taosMemoryFree(pMsg);
    nodesDestroyNode(pFromMsg);

    nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
    ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  }

  nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
}

TEST_F(BlockHandoffTest, PlanWithoutABlockHandoffFieldDecodesAsCopy) {
  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(makeTestDesc(TSDB_DATA_TYPE_INT, sizeof(int32_t), &pDesc), TSDB_CODE_SUCCESS);
  SPhysiNode* pNode = makeTestPhysiNode(QUERY_NODE_PHYSICAL_PLAN_PROJECT, BLOCK_HANDOFF_COPY, pDesc);
  ASSERT_NE(pNode, nullptr);

  char*  pJson = nullptr;
  ASSERT_EQ(nodesNodeToString(reinterpret_cast<SNode*>(pNode), false, &pJson, nullptr), TSDB_CODE_SUCCESS);
  ASSERT_NE(pJson, nullptr);

  // A plan serialized before the block handoff mode existed carries no value. Those plans always
  // executed by copying the block, so a missing field restores exactly that mode; a persisted
  // plan replayed by a newer server after a cold upgrade depends on it.
  SJson* pJsonObj = tjsonParse(pJson);
  ASSERT_NE(pJsonObj, nullptr);
  SJson* pPayload = tjsonGetObjectItem(pJsonObj, nodesNodeName(nodeType(pNode)));
  ASSERT_NE(pPayload, nullptr);
  tjsonDeleteItemFromObject(pPayload, "BlockHandoff");
  char*  pCompatJson = tjsonToUnformattedString(pJsonObj);
  ASSERT_NE(pCompatJson, nullptr);

  SNode* pDecoded = nullptr;
  ASSERT_EQ(nodesStringToNode(pCompatJson, &pDecoded), TSDB_CODE_SUCCESS);
  ASSERT_NE(pDecoded, nullptr);
  EXPECT_EQ(reinterpret_cast<SPhysiNode*>(pDecoded)->blockHandoff, BLOCK_HANDOFF_COPY);

  // An explicit UNSET is a decision the current planner wrote on the wire, so it must stay
  // undecided and keep failing the plan validator instead of silently turning into COPY.
  ASSERT_EQ(tjsonAddIntegerToObject(pPayload, "BlockHandoff", BLOCK_HANDOFF_UNSET), TSDB_CODE_SUCCESS);
  char* pUndecidedJson = tjsonToUnformattedString(pJsonObj);
  ASSERT_NE(pUndecidedJson, nullptr);
  SNode* pUndecided = nullptr;
  ASSERT_EQ(nodesStringToNode(pUndecidedJson, &pUndecided), TSDB_CODE_SUCCESS);
  ASSERT_NE(pUndecided, nullptr);
  EXPECT_EQ(reinterpret_cast<SPhysiNode*>(pUndecided)->blockHandoff, BLOCK_HANDOFF_UNSET);

  tjsonDelete(pJsonObj);
  taosMemoryFree(pUndecidedJson);
  nodesDestroyNode(pUndecided);
  taosMemoryFree(pCompatJson);
  taosMemoryFree(pJson);
  nodesDestroyNode(pDecoded);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
}

// =============================================================================================
// Handoff accounting: EXPLAIN ANALYZE has to be able to prove the transfer path ran
// =============================================================================================

TEST_F(BlockHandoffTest, ExecInfoReportsTheHandoffCounter) {
  ProjectFixture fixture;
  ASSERT_EQ(fixture.init(pTaskInfo_, {7, 8}), TSDB_CODE_SUCCESS);

  // A fresh operator has handed nothing over, and says so.
  EXPECT_EQ(fixture.pOperator->numBlockHandoffs, 0u);

  for (int32_t i = 0; i < 2; ++i) {
    SSDataBlock* pBlock = nullptr;
    ASSERT_EQ(fixture.handOff(&pBlock), TSDB_CODE_SUCCESS);
    ASSERT_NE(pBlock, nullptr);
    qReturnHandoffBlock(pTaskInfo_, pBlock);
  }
  // The counter belongs to the operator, not to the executor loop, so the fixture has to bump it
  // the same way qExecTaskOpt does. What is under test is that getOperatorExplainExecInfo reports
  // the value verbatim, not that the fixture increments it.
  fixture.pOperator->numBlockHandoffs = 2;

  SArray* pExecInfo = taosArrayInit(4, sizeof(SExplainExecInfo));
  ASSERT_NE(pExecInfo, nullptr);
  ASSERT_EQ(getOperatorExplainExecInfo(fixture.pOperator, pExecInfo), TSDB_CODE_SUCCESS);
  ASSERT_GE(taosArrayGetSize(pExecInfo), 1);

  const SExplainExecInfo* pInfo = static_cast<const SExplainExecInfo*>(taosArrayGet(pExecInfo, 0));
  ASSERT_NE(pInfo, nullptr);
  EXPECT_EQ(pInfo->numOfBlockHandoffs, 2u);
  // Both blocks were given back above, and both pops ahead of that found the pool empty, so the
  // return half is populated as well: this is the join point an e2e assertion relies on.
  EXPECT_EQ(pInfo->numOfBlockReturns, 2u);

  taosArrayDestroy(pExecInfo);
  fixture.cleanup();
}

TEST_F(BlockHandoffTest, ExecInfoReportsPoolReuseOnlyFromTheHandoffOperator) {
  // The pool is task-scoped, so every operator in the task shares it. Reporting its counters from
  // every operator would make one operator's recycling look like another's -- and would make
  // "returns < handoffs" meaningless, since handoffs is per operator. So the counters are reported
  // only where the operator itself handed a block off.
  ProjectFixture fixture;
  ASSERT_EQ(fixture.init(pTaskInfo_, {1, 2}), TSDB_CODE_SUCCESS);

  // Produce one block and give it back, which is one put and one hit in the shared pool.
  for (int32_t i = 0; i < 2; ++i) {
    SSDataBlock* pBlock = nullptr;
    ASSERT_EQ(fixture.handOff(&pBlock), TSDB_CODE_SUCCESS);
    ASSERT_NE(pBlock, nullptr);
    qReturnHandoffBlock(pTaskInfo_, pBlock);
  }
  ASSERT_EQ(pTaskInfo_->blockPool.numPuts, 2);
  ASSERT_GT(pTaskInfo_->blockPool.numHits, 0);

  SArray* pExecInfo = taosArrayInit(4, sizeof(SExplainExecInfo));
  ASSERT_NE(pExecInfo, nullptr);
  ASSERT_EQ(getOperatorExplainExecInfo(fixture.pOperator, pExecInfo), TSDB_CODE_SUCCESS);
  ASSERT_GE(taosArrayGetSize(pExecInfo), 2);

  // Record 0 is the operator under test; it never bumped numBlockHandoffs, so it must not claim
  // the pool's numbers even though they are non-zero.
  const SExplainExecInfo* pSelf = static_cast<const SExplainExecInfo*>(taosArrayGet(pExecInfo, 0));
  ASSERT_NE(pSelf, nullptr);
  EXPECT_EQ(pSelf->numOfBlockHandoffs, 0u);
  EXPECT_EQ(pSelf->numOfBlockReturns, 0u);
  EXPECT_EQ(pSelf->numOfBlockPoolHits, 0u);

  // Once it does report a handoff, the pool numbers come with it.
  fixture.pOperator->numBlockHandoffs = 2;
  taosArrayClear(pExecInfo);
  ASSERT_EQ(getOperatorExplainExecInfo(fixture.pOperator, pExecInfo), TSDB_CODE_SUCCESS);
  pSelf = static_cast<const SExplainExecInfo*>(taosArrayGet(pExecInfo, 0));
  ASSERT_NE(pSelf, nullptr);
  EXPECT_EQ(pSelf->numOfBlockReturns, (uint64_t)pTaskInfo_->blockPool.numPuts);
  EXPECT_EQ(pSelf->numOfBlockPoolHits, (uint64_t)pTaskInfo_->blockPool.numHits);

  taosArrayDestroy(pExecInfo);
  fixture.cleanup();
}

TEST_F(BlockHandoffTest, ExecInfoWithoutAPoolReportsNoRecycleCounters) {
  // An operator that was built outside the tree builder has no pool to read. It must report zeros
  // rather than dereferencing NULL, and the handoff count still has to come through.
  ProjectFixture fixture;
  ASSERT_EQ(fixture.init(pTaskInfo_, {1}), TSDB_CODE_SUCCESS);
  fixture.pOperator->pBlockPool = nullptr;
  fixture.pOperator->numBlockHandoffs = 5;

  SArray* pExecInfo = taosArrayInit(4, sizeof(SExplainExecInfo));
  ASSERT_NE(pExecInfo, nullptr);
  ASSERT_EQ(getOperatorExplainExecInfo(fixture.pOperator, pExecInfo), TSDB_CODE_SUCCESS);
  const SExplainExecInfo* pInfo = static_cast<const SExplainExecInfo*>(taosArrayGet(pExecInfo, 0));
  ASSERT_NE(pInfo, nullptr);
  EXPECT_EQ(pInfo->numOfBlockHandoffs, 5u);
  EXPECT_EQ(pInfo->numOfBlockReturns, 0u);
  EXPECT_EQ(pInfo->numOfBlockPoolHits, 0u);

  taosArrayDestroy(pExecInfo);
  fixture.cleanup();
}

TEST_F(BlockHandoffTest, ExplainExecInfoSurvivesSerialization) {
  SExplainRsp rsp = {};
  rsp.numOfPlans = 1;
  rsp.subplanInfo = static_cast<SExplainExecInfo*>(taosMemoryCalloc(1, sizeof(SExplainExecInfo)));
  ASSERT_NE(rsp.subplanInfo, nullptr);
  rsp.subplanInfo[0].numOfRows = 11;
  rsp.subplanInfo[0].execTimes = 3;
  rsp.subplanInfo[0].numOfBlockHandoffs = 42;

  rsp.numOfParaExecInfo = 1;
  rsp.paraExecInfo = static_cast<SExplainParaExecInfo*>(taosMemoryCalloc(1, sizeof(SExplainParaExecInfo)));
  ASSERT_NE(rsp.paraExecInfo, nullptr);
  rsp.paraExecInfo[0].execInfo.numOfBlockHandoffs = 7;

  int32_t len = 0;
  char    buf[1024] = {0};
  len = tSerializeSExplainRsp(buf, sizeof(buf), &rsp);
  ASSERT_GT(len, 0);

  SExplainRsp decoded = {};
  ASSERT_EQ(tDeserializeSExplainRsp(buf, len, &decoded), TSDB_CODE_SUCCESS);
  ASSERT_EQ(decoded.numOfPlans, 1);
  EXPECT_EQ(decoded.subplanInfo[0].numOfBlockHandoffs, 42u);
  ASSERT_EQ(decoded.numOfParaExecInfo, 1);
  EXPECT_EQ(decoded.paraExecInfo[0].execInfo.numOfBlockHandoffs, 7u);

  tFreeSExplainRsp(&decoded);
  taosMemoryFree(rsp.subplanInfo);
  taosMemoryFree(rsp.paraExecInfo);
}

TEST_F(BlockHandoffTest, RecycleCountersSurviveSerialization) {
  SExplainRsp rsp = {};
  rsp.numOfPlans = 2;
  rsp.subplanInfo = static_cast<SExplainExecInfo*>(taosMemoryCalloc(2, sizeof(SExplainExecInfo)));
  ASSERT_NE(rsp.subplanInfo, nullptr);
  rsp.subplanInfo[0].numOfBlockHandoffs = 9;
  rsp.subplanInfo[0].numOfBlockReturns = 9;
  rsp.subplanInfo[0].numOfBlockPoolHits = 7;
  rsp.subplanInfo[1].numOfBlockHandoffs = 1;
  rsp.subplanInfo[1].numOfBlockReturns = 1;
  rsp.subplanInfo[1].numOfBlockPoolHits = 0;

  rsp.numOfParaExecInfo = 1;
  rsp.paraExecInfo = static_cast<SExplainParaExecInfo*>(taosMemoryCalloc(1, sizeof(SExplainParaExecInfo)));
  ASSERT_NE(rsp.paraExecInfo, nullptr);
  rsp.paraExecInfo[0].execInfo.numOfBlockHandoffs = 3;
  rsp.paraExecInfo[0].execInfo.numOfBlockReturns = 3;
  rsp.paraExecInfo[0].execInfo.numOfBlockPoolHits = 2;

  char buf[1024] = {0};
  int32_t len = tSerializeSExplainRsp(buf, sizeof(buf), &rsp);
  ASSERT_GT(len, 0);

  SExplainRsp decoded = {};
  ASSERT_EQ(tDeserializeSExplainRsp(buf, len, &decoded), TSDB_CODE_SUCCESS);
  ASSERT_EQ(decoded.numOfPlans, 2);
  EXPECT_EQ(decoded.subplanInfo[0].numOfBlockReturns, 9u);
  EXPECT_EQ(decoded.subplanInfo[0].numOfBlockPoolHits, 7u);
  EXPECT_EQ(decoded.subplanInfo[1].numOfBlockReturns, 1u);
  EXPECT_EQ(decoded.subplanInfo[1].numOfBlockPoolHits, 0u);
  ASSERT_EQ(decoded.numOfParaExecInfo, 1);
  EXPECT_EQ(decoded.paraExecInfo[0].execInfo.numOfBlockReturns, 3u);
  EXPECT_EQ(decoded.paraExecInfo[0].execInfo.numOfBlockPoolHits, 2u);

  tFreeSExplainRsp(&decoded);
  taosMemoryFree(rsp.subplanInfo);
  taosMemoryFree(rsp.paraExecInfo);
}

TEST_F(BlockHandoffTest, RecycleCountersAreAbsentInTheOlderWireFormat) {
  // A peer that knows only the first trailer sends handoff counts and stops. The decoder must
  // accept that stream -- and must not read the recycle counters out of whatever happens to be
  // left in the buffer. The old stream is exactly the new one minus its second trailer, so it is
  // built by serializing and cutting those bytes off, then fixing up the body length that
  // tStartEncode/tEndEncode wrote at the head of the message.
  SExplainRsp rsp = {};
  rsp.numOfPlans = 1;
  rsp.subplanInfo = static_cast<SExplainExecInfo*>(taosMemoryCalloc(1, sizeof(SExplainExecInfo)));
  ASSERT_NE(rsp.subplanInfo, nullptr);
  rsp.subplanInfo[0].numOfRows = 4;
  rsp.subplanInfo[0].numOfBlockHandoffs = 6;
  rsp.subplanInfo[0].numOfBlockReturns = 6;
  rsp.subplanInfo[0].numOfBlockPoolHits = 5;

  char buf[1024] = {0};
  int32_t len = tSerializeSExplainRsp(buf, sizeof(buf), &rsp);
  ASSERT_GT(len, 0);

  // One plan record, two recycle counters of 8 bytes each, dropped from the tail.
  const int32_t cut = (int32_t)(sizeof(uint64_t) * 2 * rsp.numOfPlans);
  const int32_t oldLen = len - cut;
  ASSERT_GT(oldLen, (int32_t)sizeof(int32_t));
  int32_t bodyLen = 0;
  memcpy(&bodyLen, buf, sizeof(bodyLen));
  bodyLen -= cut;
  memcpy(buf, &bodyLen, sizeof(bodyLen));

  SExplainRsp decoded = {};
  ASSERT_EQ(tDeserializeSExplainRsp(buf, oldLen, &decoded), TSDB_CODE_SUCCESS);
  ASSERT_EQ(decoded.numOfPlans, 1);
  EXPECT_EQ(decoded.subplanInfo[0].numOfBlockHandoffs, 6u);
  EXPECT_EQ(decoded.subplanInfo[0].numOfBlockReturns, 0u);
  EXPECT_EQ(decoded.subplanInfo[0].numOfBlockPoolHits, 0u);

  tFreeSExplainRsp(&decoded);
  taosMemoryFree(rsp.subplanInfo);
}

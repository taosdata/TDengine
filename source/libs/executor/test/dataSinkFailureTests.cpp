// Copyright (c) 2026 TAOS Data, Inc.
//
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// Regression tests for result-block sealing failures, dispatcher error propagation and builder
// ownership when a seal or enqueue fails.

#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>

#include "dataSinkInt.h"
#include "dataSinkMgt.h"
#include "nodes.h"
#include "planner.h"
#include "querynodes.h"
#include "resultBlockBuilder.h"
#include "stub.h"
#include "taos.h"
#include "taoserror.h"
#include "tdatablock.h"
#include "tglobal.h"
#include "tqueue.h"

namespace {

struct RestoreQueryResultMergeBytes {
  int32_t saved;
  explicit RestoreQueryResultMergeBytes(int32_t value) : saved(tsQueryResultMergeBytes) { tsQueryResultMergeBytes = value; }
  ~RestoreQueryResultMergeBytes() { tsQueryResultMergeBytes = saved; }
};

int32_t makeSinkTestBlock(SSDataBlock** ppBlock, int32_t value) {
  SSDataBlock* block = nullptr;
  int32_t code = createDataBlock(&block);
  if (code != TSDB_CODE_SUCCESS) return code;
  SColumnInfoData column = createColumnInfoData(TSDB_DATA_TYPE_INT, sizeof(int32_t), 1);
  code = blockDataAppendColInfo(block, &column);
  if (code == TSDB_CODE_SUCCESS) code = blockDataEnsureCapacity(block, 1);
  if (code == TSDB_CODE_SUCCESS) {
    auto* pCol = static_cast<SColumnInfoData*>(taosArrayGet(block->pDataBlock, 0));
    code = pCol == nullptr ? TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR
                           : colDataSetVal(pCol, 0, reinterpret_cast<const char*>(&value), false);
  }
  if (code != TSDB_CODE_SUCCESS) {
    blockDataDestroy(block);
    return code;
  }
  block->info.rows = 1;
  *ppBlock = block;
  return TSDB_CODE_SUCCESS;
}

void prepareDataSharderInput(SQueryParaReq* pInput) {
  ASSERT_NE(nullptr, pInput);
  pInput->range.type = PARA_EXEC_TABLE;
  pInput->range.tableListVersion = 1;
  pInput->range.range.ordinal.begin = pInput->inputShardId;
  pInput->range.range.ordinal.end = pInput->inputShardId + 1;
  ASSERT_EQ(TSDB_CODE_SUCCESS, tBuildQueryParaReqChecksum(pInput));
}

int32_t dsCreateDataSharderSink(const SParaExecDesc* pDesc, SArray* inputs, DataSinkHandle* pSink,
                                 bool localBlockExchange = false) {
  if (pDesc == nullptr || pSink == nullptr) {
    return TSDB_CODE_INVALID_PARA;
  }

  SDataSharderNode* pNode = nullptr;
  int32_t           code = nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_SHARDER, (SNode**)&pNode);
  if (code != TSDB_CODE_SUCCESS || pNode == nullptr) {
    return code == TSDB_CODE_SUCCESS ? terrno : code;
  }
  pNode->outputMode = pDesc->outputMode;
  pNode->outputShardCount = (pDesc->outputMode == OUTPUT_SHARD_HASH_GROUP ||
                             pDesc->outputMode == OUTPUT_SHARD_STATIC_ROUTE) &&
                                    pDesc->maxParaCount > 0
                                ? pDesc->maxParaCount
                                : (inputs == nullptr ? 0 : (int32_t)taosArrayGetSize(inputs));
  pNode->inputShardCount = inputs == nullptr ? 0 : (int32_t)taosArrayGetSize(inputs);
  pNode->localBlockExchange = localBlockExchange;
  if (pDesc->pGroupKeySlots != nullptr) {
    pNode->pGroupKeySlots = taosArrayDup(pDesc->pGroupKeySlots, nullptr);
    if (pNode->pGroupKeySlots == nullptr) {
      nodesDestroyNode((SNode*)pNode);
      return terrno;
    }
  }

  SDataSinkManager* pManager = (SDataSinkManager*)taosMemoryCalloc(1, sizeof(SDataSinkManager));
  if (pManager == nullptr) {
    nodesDestroyNode((SNode*)pNode);
    return terrno;
  }

  SDataSinkNode* pSinkNode = (SDataSinkNode*)pNode;
  return dsCreateDataSinker(pManager, &pSinkNode, pSink, nullptr, "test-sharder", false);
}

int32_t makeDispatcherTestDesc(SDataBlockDescNode** ppDesc) {
  SDataBlockDescNode* pDesc = nullptr;
  int32_t code = nodesMakeNode(QUERY_NODE_DATABLOCK_DESC, reinterpret_cast<SNode**>(&pDesc));
  if (code != TSDB_CODE_SUCCESS) return code;
  SSlotDescNode* pSlot = nullptr;
  code = nodesMakeNode(QUERY_NODE_SLOT_DESC, reinterpret_cast<SNode**>(&pSlot));
  if (code != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
    return code;
  }
  pSlot->slotId = 1;
  pSlot->dataType.type = TSDB_DATA_TYPE_INT;
  pSlot->dataType.bytes = sizeof(int32_t);
  pSlot->output = true;
  pDesc->totalRowSize = sizeof(int32_t);
  pDesc->outputRowSize = sizeof(int32_t);
  code = nodesListMakeStrictAppend(&pDesc->pSlots, reinterpret_cast<SNode*>(pSlot));
  pSlot = nullptr;
  if (code != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(reinterpret_cast<SNode*>(pDesc));
    return code;
  }
  *ppDesc = pDesc;
  return TSDB_CODE_SUCCESS;
}

class ResultBlockBuilderLeakTest : public ::testing::Test {
 protected:
  static ResultBlockBuilderLeakTest* active;
  Stub stub;
  int64_t compactSize = 0;
  void* compactPtr = nullptr;
  int compactFrees = 0;
  bool failSealed = false;

  static void* callocHook(int64_t num, int64_t size) {
    if (active->failSealed && num == 1 && size == static_cast<int64_t>(sizeof(SRBSealedBlock))) {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return nullptr;
    }
    active->stub.reset(taosMemCalloc);
    void* p = taosMemCalloc(num, size);
    active->stub.set(taosMemCalloc, callocHook);
    return p;
  }

  static void* mallocHook(int64_t size) {
    active->stub.reset(taosMemMalloc);
    void* p = taosMemMalloc(size);
    active->stub.set(taosMemMalloc, mallocHook);
    if (active->failSealed && active->compactPtr == nullptr && size == active->compactSize) {
      active->compactPtr = p;
    }
    return p;
  }

  static void freeHook(void* ptr) {
    if (active->failSealed && ptr != nullptr && ptr == active->compactPtr) {
      ++active->compactFrees;
    }
    active->stub.reset(taosMemFree);
    taosMemFree(ptr);
    active->stub.set(taosMemFree, freeHook);
  }

  void SetUp() override { active = this; }
  void TearDown() override {
    stub.reset(taosMemCalloc);
    stub.reset(taosMemMalloc);
    stub.reset(taosMemFree);
    active = nullptr;
  }
};

ResultBlockBuilderLeakTest* ResultBlockBuilderLeakTest::active = nullptr;

TEST_F(ResultBlockBuilderLeakTest, SealAllocationFailureFreesCompactPayload) {
  SSDataBlock* block = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, makeSinkTestBlock(&block, 7));

  SRBBuilder* baselineBuilder = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, rbCreateWithCols(block, false, 0, &baselineBuilder));
  ASSERT_EQ(TSDB_CODE_SUCCESS, rbAppend(baselineBuilder, block));
  SRBSealedBlock* baseline = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, rbSeal(baselineBuilder, &baseline));
  ASSERT_NE(nullptr, baseline);
  compactSize = baseline->totalLen;
  rbSealedDestroy(baseline);

  SRBBuilder* builder = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, rbCreateWithCols(block, false, 0, &builder));
  ASSERT_EQ(TSDB_CODE_SUCCESS, rbAppend(builder, block));

  failSealed = true;
  stub.set(taosMemCalloc, callocHook);
  stub.set(taosMemMalloc, mallocHook);
  stub.set(taosMemFree, freeHook);
  SRBSealedBlock* sealed = nullptr;
  EXPECT_NE(TSDB_CODE_SUCCESS, rbSeal(builder, &sealed));
  EXPECT_EQ(nullptr, sealed);
  EXPECT_NE(nullptr, compactPtr);
  EXPECT_EQ(1, compactFrees);

  failSealed = false;
  rbDestroy(builder);
  blockDataDestroy(block);
}

TEST(DataDispatcherErrorLatchTest, EndPutSealFailureFailsFetch) {
  RestoreQueryResultMergeBytes restoreMergeBytes(1024);

  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, makeDispatcherTestDesc(&pDesc));
  SDataDispatcherNode* pNode = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_DISPATCH, reinterpret_cast<SNode**>(&pNode)));
  pNode->sink.pInputDataBlockDesc = pDesc;
  auto* pManager = static_cast<SDataSinkManager*>(taosMemoryCalloc(1, sizeof(SDataSinkManager)));
  ASSERT_NE(nullptr, pManager);
  SDataSinkNode* pSinkNode = reinterpret_cast<SDataSinkNode*>(pNode);
  DataSinkHandle sink = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, dsCreateDataSinker(pManager, &pSinkNode, &sink, nullptr, "test-dispatcher", false));
  ASSERT_NE(nullptr, sink);

  SSDataBlock* block = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, makeSinkTestBlock(&block, 42));
  SInputData input = {.pData = block};
  bool shouldContinue = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS, dsPutDataBlock(sink, &input, &shouldContinue));

  {
    Stub stub;
    stub.set(rbSeal, +[](SRBBuilder*, SRBSealedBlock**) -> int32_t { return TSDB_CODE_OUT_OF_MEMORY; });
    dsEndPut(sink, 0);
  }

  int64_t len = -1;
  int64_t rawLen = -1;
  bool queryEnd = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS, dsGetOutputShardLength(sink, 0, &len, &rawLen, &queryEnd));
  EXPECT_EQ(0, len);
  EXPECT_TRUE(queryEnd);
  SOutputData output = {};
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, dsGetOutputShard(sink, 0, &output));
  shouldContinue = false;
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, dsPutDataBlock(sink, &input, &shouldContinue));

  blockDataDestroy(block);
  dsDestroyDataSinker(sink);
}

class SharderSealFailureTest : public ::testing::Test {
 protected:
  static SharderSealFailureTest* active;
  Stub stub;
  int destroyCalls = 0;

  static int32_t failSeal(SRBBuilder*, int64_t, SRBSealedBlock**) { return TSDB_CODE_OUT_OF_MEMORY; }

  static void recordDestroy(SRBBuilder* builder) {
    ++active->destroyCalls;
    active->stub.reset(rbDestroy);
    rbDestroy(builder);
    active->stub.set(rbDestroy, recordDestroy);
  }

  void SetUp() override { active = this; }
  void TearDown() override {
    stub.reset(rbSealWithRows);
    stub.reset(rbDestroy);
    active = nullptr;
  }
};

SharderSealFailureTest* SharderSealFailureTest::active = nullptr;

TEST_F(SharderSealFailureTest, EndProducerSealFailureDestroysBuilder) {
  RestoreQueryResultMergeBytes restoreMergeBytes(1024);
  SParaExecDesc desc = {.enabled = true, .outputMode = OUTPUT_SHARD_KEEP_INPUT};
  SArray* inputs = taosArrayInit(1, sizeof(SQueryParaReq));
  ASSERT_NE(nullptr, inputs);
  SQueryParaReq inputShard = {.paraId = 0, .inputShardId = 0};
  prepareDataSharderInput(&inputShard);
  ASSERT_NE(nullptr, taosArrayPush(inputs, &inputShard));

  DataSinkHandle sink = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, dsCreateDataSharderSink(&desc, inputs, &sink));
  ASSERT_EQ(TSDB_CODE_SUCCESS, dsPrepareProducers(sink, 1));
  DataSinkProducerHandle producer = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, dsRegisterProducer(sink, 0, &producer));

  SSDataBlock* block = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, makeSinkTestBlock(&block, 5));
  block->info.id.groupId = 1;
  SInputData input = {.pData = block};
  bool shouldContinue = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS, dsPutDataBlockByProducer(producer, &input, &shouldContinue));
  EXPECT_TRUE(shouldContinue);

  stub.set(rbSealWithRows, failSeal);
  stub.set(rbDestroy, recordDestroy);
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, dsEndPutByProducer(producer, 0));
  EXPECT_EQ(1, destroyCalls);

  dsReleaseProducer(producer);
  dsDestroyDataSinker(sink);
  EXPECT_EQ(1, destroyCalls);
  blockDataDestroy(block);
  taosArrayDestroy(inputs);
}

TEST(DataDispatcherErrorLatchTest, EndPutEnqueueFailureFailsFetch) {
  RestoreQueryResultMergeBytes restoreMergeBytes(1024);

  SDataBlockDescNode* pDesc = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, makeDispatcherTestDesc(&pDesc));
  SDataDispatcherNode* pNode = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS,
            nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_DISPATCH, reinterpret_cast<SNode**>(&pNode)));
  pNode->sink.pInputDataBlockDesc = pDesc;
  auto* pManager = static_cast<SDataSinkManager*>(taosMemoryCalloc(1, sizeof(SDataSinkManager)));
  ASSERT_NE(nullptr, pManager);
  SDataSinkNode* pSinkNode = reinterpret_cast<SDataSinkNode*>(pNode);
  DataSinkHandle sink = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, dsCreateDataSinker(pManager, &pSinkNode, &sink, nullptr, "test-dispatcher", false));
  ASSERT_NE(nullptr, sink);

  SSDataBlock* block = nullptr;
  ASSERT_EQ(TSDB_CODE_SUCCESS, makeSinkTestBlock(&block, 42));
  SInputData input = {.pData = block};
  bool shouldContinue = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS, dsPutDataBlock(sink, &input, &shouldContinue));

  {
    Stub stub;
    stub.set(taosWriteQitem, +[](STaosQueue*, void*) -> int32_t { return TSDB_CODE_OUT_OF_MEMORY; });
    dsEndPut(sink, 0);
  }

  int64_t len = -1;
  int64_t rawLen = -1;
  bool queryEnd = false;
  ASSERT_EQ(TSDB_CODE_SUCCESS, dsGetOutputShardLength(sink, 0, &len, &rawLen, &queryEnd));
  EXPECT_EQ(0, len);
  EXPECT_TRUE(queryEnd);
  SOutputData output = {};
  EXPECT_EQ(TSDB_CODE_OUT_OF_MEMORY, dsGetOutputShard(sink, 0, &output));

  blockDataDestroy(block);
  dsDestroyDataSinker(sink);
}

}  // namespace

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
 *
 * SPDX-License-Identifier: AGPL-3.0-or-later
 *
 * This program is free software: you can use, redistribute, and/or modify
 * it under the terms of the GNU Affero General Public License, version 3
 * or later ("AGPL"), as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <vector>

#include "executor.h"
#include "functionMgt.h"
#include "nodes.h"
#include "osEnv.h"
#include "plannodes.h"
#include "querytask.h"
#include "streamTimeAlignBatch.h"
#include "taoserror.h"
#include "tdatablock.h"
#include "ttime.h"

namespace {

STimeWindow makeWindow(int64_t skey, int64_t ekey) {
  STimeWindow window = {};
  window.skey = skey;
  window.ekey = ekey;
  return window;
}

SSDataBlock* makeTimestampValueBlock(const std::vector<int64_t>& timestamps,
                                     const std::vector<int64_t>& values) {
  if (timestamps.size() != values.size()) return nullptr;
  SSDataBlock* pBlock = nullptr;
  if (createDataBlock(&pBlock) != TSDB_CODE_SUCCESS) return nullptr;

  SColumnInfoData tsInfo = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 1);
  SColumnInfoData valueInfo = createColumnInfoData(TSDB_DATA_TYPE_BIGINT, sizeof(int64_t), 2);
  if (blockDataAppendColInfo(pBlock, &tsInfo) != TSDB_CODE_SUCCESS ||
      blockDataAppendColInfo(pBlock, &valueInfo) != TSDB_CODE_SUCCESS ||
      blockDataEnsureCapacity(pBlock, static_cast<int32_t>(timestamps.size())) != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    return nullptr;
  }

  auto* pTs = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 0));
  auto* pValue = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 1));
  for (int32_t i = 0; i < static_cast<int32_t>(timestamps.size()); ++i) {
    if (colDataSetVal(pTs, i, reinterpret_cast<const char*>(&timestamps[i]), false) != TSDB_CODE_SUCCESS ||
        colDataSetVal(pValue, i, reinterpret_cast<const char*>(&values[i]), false) != TSDB_CODE_SUCCESS) {
      blockDataDestroy(pBlock);
      return nullptr;
    }
  }
  pBlock->info.rows = static_cast<int32_t>(timestamps.size());
  return pBlock;
}

void expectSingleRow(const SSDataBlock* pBlock, int64_t expectedTs, int64_t expectedValue) {
  ASSERT_NE(pBlock, nullptr);
  ASSERT_EQ(pBlock->info.rows, 1);
  const auto* pTs = static_cast<const SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 0));
  const auto* pValue = static_cast<const SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 1));
  ASSERT_NE(pTs, nullptr);
  ASSERT_NE(pValue, nullptr);
  EXPECT_EQ(*reinterpret_cast<const int64_t*>(colDataGetData(pTs, 0)), expectedTs);
  EXPECT_EQ(*reinterpret_cast<const int64_t*>(colDataGetData(pValue, 0)), expectedValue);
}

SSDataBlock* makeWideTimestampBlock(int32_t rows, int32_t width) {
  SSDataBlock* pBlock = nullptr;
  if (createDataBlock(&pBlock) != TSDB_CODE_SUCCESS) return nullptr;
  SColumnInfoData tsInfo = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 1);
  SColumnInfoData valueInfo = createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, width, 2);
  if (blockDataAppendColInfo(pBlock, &tsInfo) != TSDB_CODE_SUCCESS ||
      blockDataAppendColInfo(pBlock, &valueInfo) != TSDB_CODE_SUCCESS ||
      blockDataEnsureCapacity(pBlock, rows) != TSDB_CODE_SUCCESS) {
    blockDataDestroy(pBlock);
    return nullptr;
  }

  std::vector<char> value(width);
  varDataSetLen(value.data(), width - VARSTR_HEADER_SIZE);
  std::memset(varDataVal(value.data()), 'x', width - VARSTR_HEADER_SIZE);
  auto* pTs = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 0));
  auto* pValue = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 1));
  for (int32_t i = 0; i < rows; ++i) {
    int64_t ts = i;
    if (colDataSetVal(pTs, i, reinterpret_cast<const char*>(&ts), false) != TSDB_CODE_SUCCESS ||
        colDataSetVal(pValue, i, value.data(), false) != TSDB_CODE_SUCCESS) {
      blockDataDestroy(pBlock);
      return nullptr;
    }
  }
  pBlock->info.rows = rows;
  return pBlock;
}

SSDataBlock* makeNullableTimestampValueBlock(const std::vector<int64_t>& timestamps,
                                             const std::vector<int64_t>& values,
                                             const std::vector<bool>& nulls) {
  SSDataBlock* pBlock = makeTimestampValueBlock(timestamps, values);
  if (pBlock == nullptr || nulls.size() != values.size()) return nullptr;
  auto* pValue = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 1));
  for (int32_t i = 0; i < static_cast<int32_t>(nulls.size()); ++i) {
    if (nulls[i]) colDataSetNULL(pValue, i);
  }
  return pBlock;
}

TEST(StreamTimeAlignBatchSliceTest, ReusesCarryAcrossWindowsWithoutRescanning) {
  SSDataBlock* pBlock = makeTimestampValueBlock({90, 100, 200, 300, 400}, {9, 1, 2, 3, 4});
  ASSERT_NE(pBlock, nullptr);

  SStreamTimeAlignBatchSlice slice = {};
  streamTimeAlignBatchSliceInit(&slice, 0);
  for (int32_t i = 0; i < 3; ++i) {
    SSDataBlock* pOut = nullptr;
    bool         windowDone = false;
    STimeWindow  window = makeWindow((i + 1) * 100, (i + 1) * 100);
    ASSERT_EQ(streamTimeAlignBatchSliceStep(&slice, i == 0 ? pBlock : nullptr, false, &window, &pOut,
                                            &windowDone),
              TSDB_CODE_SUCCESS);
    ASSERT_TRUE(windowDone);
    expectSingleRow(pOut, (i + 1) * 100, i + 1);
  }
  EXPECT_EQ(slice.carryRow, 2);
  EXPECT_EQ(slice.carryRows, 3);
  EXPECT_GT(slice.carryPeakBytes, blockGetEncodeSizeOfRows(pBlock, 1, 4));
  EXPECT_LE(slice.carryPeakBytes, STREAM_TIME_ALIGN_BATCH_MAX_CARRY_BYTES);
  streamTimeAlignBatchSliceDestroy(&slice);
  blockDataDestroy(pBlock);
}

TEST(StreamTimeAlignBatchSliceTest, SkipsGapRowsAndCompletesEmptyWindowAtEof) {
  SSDataBlock* pBlock = makeTimestampValueBlock({100, 300}, {1, 3});
  ASSERT_NE(pBlock, nullptr);
  SStreamTimeAlignBatchSlice slice = {};
  streamTimeAlignBatchSliceInit(&slice, 0);

  SSDataBlock* pOut = nullptr;
  bool         done = false;
  STimeWindow  window = makeWindow(200, 200);
  ASSERT_EQ(streamTimeAlignBatchSliceStep(&slice, pBlock, false, &window, &pOut, &done), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(done);
  ASSERT_EQ(pOut, nullptr);

  window = makeWindow(300, 300);
  ASSERT_EQ(streamTimeAlignBatchSliceStep(&slice, nullptr, false, &window, &pOut, &done), TSDB_CODE_SUCCESS);
  ASSERT_FALSE(done);
  expectSingleRow(pOut, 300, 3);

  ASSERT_EQ(streamTimeAlignBatchSliceStep(&slice, nullptr, true, &window, &pOut, &done), TSDB_CODE_SUCCESS);
  ASSERT_TRUE(done);
  ASSERT_EQ(pOut, nullptr);

  window = makeWindow(400, 400);
  ASSERT_EQ(streamTimeAlignBatchSliceStep(&slice, nullptr, true, &window, &pOut, &done), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(done);
  EXPECT_EQ(pOut, nullptr);
  streamTimeAlignBatchSliceDestroy(&slice);
  blockDataDestroy(pBlock);
}

TEST(StreamTimeAlignBatchSliceTest, RejectsNonMonotonicInput) {
  SSDataBlock* pBlock = makeTimestampValueBlock({100, 90}, {1, 0});
  ASSERT_NE(pBlock, nullptr);
  SStreamTimeAlignBatchSlice slice = {};
  streamTimeAlignBatchSliceInit(&slice, 0);
  SSDataBlock* pOut = nullptr;
  bool         done = false;
  STimeWindow  window = makeWindow(0, 100);
  EXPECT_EQ(streamTimeAlignBatchSliceStep(&slice, pBlock, false, &window, &pOut, &done),
            TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  streamTimeAlignBatchSliceDestroy(&slice);
  blockDataDestroy(pBlock);
}

TEST(StreamTimeAlignBatchSliceTest, RejectsDuplicateAndCrossBlockRegressionUntilReset) {
  SSDataBlock* pDuplicates = makeTimestampValueBlock({100, 100}, {1, 1});
  SSDataBlock* pFirst = makeTimestampValueBlock({100}, {1});
  SSDataBlock* pEarlier = makeTimestampValueBlock({90}, {0});
  ASSERT_NE(pDuplicates, nullptr);
  ASSERT_NE(pFirst, nullptr);
  ASSERT_NE(pEarlier, nullptr);

  SStreamTimeAlignBatchSlice slice = {};
  streamTimeAlignBatchSliceInit(&slice, 0);
  SSDataBlock* pOut = nullptr;
  bool         done = false;
  STimeWindow  window = makeWindow(100, 100);
  EXPECT_EQ(streamTimeAlignBatchSliceStep(&slice, pDuplicates, false, &window, &pOut, &done),
            TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);

  streamTimeAlignBatchSliceReset(&slice);
  ASSERT_EQ(streamTimeAlignBatchSliceStep(&slice, pFirst, false, &window, &pOut, &done), TSDB_CODE_SUCCESS);
  window = makeWindow(200, 200);
  EXPECT_EQ(streamTimeAlignBatchSliceStep(&slice, pEarlier, false, &window, &pOut, &done),
            TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);

  streamTimeAlignBatchSliceReset(&slice);
  window = makeWindow(90, 90);
  EXPECT_EQ(streamTimeAlignBatchSliceStep(&slice, pEarlier, true, &window, &pOut, &done), TSDB_CODE_SUCCESS);
  expectSingleRow(pOut, 90, 0);
  streamTimeAlignBatchSliceDestroy(&slice);
  blockDataDestroy(pDuplicates);
  blockDataDestroy(pFirst);
  blockDataDestroy(pEarlier);
}

TEST(StreamTimeAlignBatchSliceTest, CarryBudgetStopsOnlyAfterCurrentWindow) {
  // The encoded suffix fits in 8 MiB, but the variable payload's retained
  // 1.5x allocation does not. The budget must reject it before copying.
  SSDataBlock* pBlock = makeWideTimestampBlock(3800, 2048);
  ASSERT_NE(pBlock, nullptr);
  SStreamTimeAlignBatchSlice slice = {};
  streamTimeAlignBatchSliceInit(&slice, 0);
  SSDataBlock* pOut = nullptr;
  bool         done = false;
  STimeWindow  window = makeWindow(0, 0);
  ASSERT_EQ(streamTimeAlignBatchSliceStep(&slice, pBlock, false, &window, &pOut, &done), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(done);
  EXPECT_TRUE(slice.stopAfterWindow);
  EXPECT_EQ(slice.carryRows, 0);
  ASSERT_NE(pOut, nullptr);
  EXPECT_EQ(pOut->info.rows, 1);

  // Ending the segment resets the carry. The next window is driven from a
  // fresh input range and emits its row exactly once.
  streamTimeAlignBatchSliceReset(&slice);
  pOut = nullptr;
  done = false;
  window = makeWindow(1, 1);
  ASSERT_EQ(streamTimeAlignBatchSliceStep(&slice, pBlock, false, &window, &pOut, &done), TSDB_CODE_SUCCESS);
  EXPECT_TRUE(done);
  ASSERT_NE(pOut, nullptr);
  EXPECT_EQ(pOut->info.rows, 1);
  streamTimeAlignBatchSliceDestroy(&slice);
  blockDataDestroy(pBlock);
}

TEST(StreamTimeAlignBatchFetchViewTest, BuildsEnvelopeOnlyWithoutMutatingSource) {
  constexpr int32_t kWindowCount = 40960;
  SArray*           pParams = taosArrayInit(kWindowCount, sizeof(SSTriggerCalcParam));
  ASSERT_NE(pParams, nullptr);
  for (int32_t i = 0; i < kWindowCount; ++i) {
    SSTriggerCalcParam param = {};
    const int64_t      ts = 100 + i;
    param.wstart = param.wend = ts;
    ASSERT_NE(taosArrayPush(pParams, &param), nullptr);
  }

  SStreamRuntimeFuncInfo src = {};
  src.pStreamPesudoFuncVals = pParams;
  src.curIdx = 123;
  SStreamRuntimeFuncInfo view = {};
  SArray*                pViewParams = nullptr;
  STimeWindow            envelope = makeWindow(100, 200);
  ASSERT_EQ(streamTimeAlignBatchBuildFetchView(&src, &envelope, &pViewParams, &view), TSDB_CODE_SUCCESS);
  ASSERT_NE(pViewParams, nullptr);
  EXPECT_EQ(taosArrayGetSize(pViewParams), 1);
  EXPECT_EQ(view.curIdx, 0);
  EXPECT_EQ(src.curIdx, 123);
  EXPECT_EQ(taosArrayGetSize(src.pStreamPesudoFuncVals), kWindowCount);
  const auto* pEnvelope = static_cast<const SSTriggerCalcParam*>(taosArrayGet(pViewParams, view.curIdx));
  ASSERT_NE(pEnvelope, nullptr);
  EXPECT_EQ(pEnvelope->wstart, 100);
  EXPECT_EQ(pEnvelope->wend, 200);

  streamTimeAlignBatchFreeFetchView(pViewParams);
  taosArrayDestroy(pParams);
}

TEST(StreamTimeAlignBatchFetchViewTest, RejectsUnrepresentableEnvelopeDuration) {
  SArray* pParams = taosArrayInit(1, sizeof(SSTriggerCalcParam));
  ASSERT_NE(pParams, nullptr);
  SSTriggerCalcParam param = {};
  ASSERT_NE(taosArrayPush(pParams, &param), nullptr);

  SStreamRuntimeFuncInfo src = {};
  src.pStreamPesudoFuncVals = pParams;
  SStreamRuntimeFuncInfo view = {};
  SArray*                pViewParams = nullptr;
  STimeWindow            envelope = makeWindow(INT64_MIN, INT64_MAX);
  EXPECT_EQ(streamTimeAlignBatchBuildFetchView(&src, &envelope, &pViewParams, &view), TSDB_CODE_OUT_OF_RANGE);
  EXPECT_EQ(pViewParams, nullptr);

  taosArrayDestroy(pParams);
}

bool makeBlockDesc(const std::vector<std::pair<int8_t, int32_t>>& slots, SDataBlockDescNode** ppDesc) {
  if (ppDesc == nullptr || nodesMakeNode(QUERY_NODE_DATABLOCK_DESC, reinterpret_cast<SNode**>(ppDesc)) !=
                              TSDB_CODE_SUCCESS) {
    return false;
  }
  SDataBlockDescNode* pDesc = *ppDesc;
  pDesc->precision = TSDB_TIME_PRECISION_MILLI;
  for (int32_t i = 0; i < static_cast<int32_t>(slots.size()); ++i) {
    SSlotDescNode* pSlot = nullptr;
    if (nodesMakeNode(QUERY_NODE_SLOT_DESC, reinterpret_cast<SNode**>(&pSlot)) != TSDB_CODE_SUCCESS) return false;
    pSlot->slotId = i;
    pSlot->dataType.type = slots[i].first;
    pSlot->dataType.bytes = slots[i].second;
    pSlot->output = true;
    pDesc->totalRowSize += slots[i].second;
    pDesc->outputRowSize += slots[i].second;
    if (nodesListMakeStrictAppend(&pDesc->pSlots, reinterpret_cast<SNode*>(pSlot)) != TSDB_CODE_SUCCESS) return false;
  }
  return true;
}

SColumnNode* makeColumnNode(int32_t slotId, col_id_t colId, const char* name, int8_t type, int32_t bytes,
                            bool isPrimaryTs) {
  SColumnNode* pCol = nullptr;
  if (nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode**>(&pCol)) != TSDB_CODE_SUCCESS) return nullptr;
  pCol->slotId = slotId;
  pCol->colId = colId;
  pCol->colType = COLUMN_TYPE_COLUMN;
  pCol->isPrimTs = isPrimaryTs;
  pCol->node.resType.type = type;
  pCol->node.resType.bytes = bytes;
  tstrncpy(pCol->colName, name, sizeof(pCol->colName));
  return pCol;
}

SFunctionNode* makePlaceholderNode(const char* name) {
  SFunctionNode* pFunc = nullptr;
  if (nodesMakeNode(QUERY_NODE_FUNCTION, reinterpret_cast<SNode**>(&pFunc)) != TSDB_CODE_SUCCESS) return nullptr;
  tstrncpy(pFunc->functionName, name, sizeof(pFunc->functionName));
  pFunc->node.resType.type = TSDB_DATA_TYPE_TIMESTAMP;
  pFunc->node.resType.bytes = sizeof(int64_t);
  return pFunc;
}

SOperatorNode* makeWindowComparison(const char* placeholder, EOperatorType opType) {
  SOperatorNode* pOp = nullptr;
  if (nodesMakeNode(QUERY_NODE_OPERATOR, reinterpret_cast<SNode**>(&pOp)) != TSDB_CODE_SUCCESS) return nullptr;
  pOp->opType = opType;
  pOp->pLeft = reinterpret_cast<SNode*>(
      makeColumnNode(0, PRIMARYKEY_TIMESTAMP_COL_ID, "ts", TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), true));
  pOp->pRight = reinterpret_cast<SNode*>(makePlaceholderNode(placeholder));
  pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pOp->node.resType.bytes = sizeof(bool);
  if (pOp->pLeft == nullptr || pOp->pRight == nullptr) {
    nodesDestroyNode(reinterpret_cast<SNode*>(pOp));
    return nullptr;
  }
  return pOp;
}

SLogicConditionNode* makeWindowRangeCondition() {
  SLogicConditionNode* pCond = nullptr;
  if (nodesMakeNode(QUERY_NODE_LOGIC_CONDITION, reinterpret_cast<SNode**>(&pCond)) != TSDB_CODE_SUCCESS) return nullptr;
  pCond->condType = LOGIC_COND_TYPE_AND;
  pCond->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pCond->node.resType.bytes = sizeof(bool);
  if (nodesMakeList(&pCond->pParameterList) != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(reinterpret_cast<SNode*>(pCond));
    return nullptr;
  }
  SOperatorNode* pLower = makeWindowComparison("_twstart", OP_TYPE_GREATER_EQUAL);
  SOperatorNode* pUpper = makeWindowComparison("_twend", OP_TYPE_LOWER_EQUAL);
  if (pLower == nullptr || pUpper == nullptr ||
      nodesListMakeStrictAppend(&pCond->pParameterList, reinterpret_cast<SNode*>(pLower)) != TSDB_CODE_SUCCESS ||
      nodesListMakeStrictAppend(&pCond->pParameterList, reinterpret_cast<SNode*>(pUpper)) != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(reinterpret_cast<SNode*>(pCond));
    return nullptr;
  }
  return pCond;
}

bool makeStreamExchange(SExchangePhysiNode** ppNode, SOperatorInfo* pOp, bool localExec = false,
                        bool dynamicEmpty = false) {
  if (ppNode == nullptr || pOp == nullptr ||
      nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_EXCHANGE, reinterpret_cast<SNode**>(ppNode)) != TSDB_CODE_SUCCESS) {
    return false;
  }
  (*ppNode)->node.dynamicOp = dynamicEmpty;
  if (dynamicEmpty) {
    pOp->operatorType = QUERY_NODE_PHYSICAL_PLAN_EXCHANGE;
    pOp->pPhyNode = reinterpret_cast<SPhysiNode*>(*ppNode);
    return true;
  }
  SDownstreamSourceNode* pSource = nullptr;
  if (nodesMakeNode(QUERY_NODE_DOWNSTREAM_SOURCE, reinterpret_cast<SNode**>(&pSource)) != TSDB_CODE_SUCCESS) {
    return false;
  }
  pSource->localExec = localExec;
  pSource->fetchMsgType = TDMT_STREAM_FETCH;
  if (nodesListMakeStrictAppend(&(*ppNode)->pSrcEndPoints, reinterpret_cast<SNode*>(pSource)) != TSDB_CODE_SUCCESS) {
    nodesDestroyNode(reinterpret_cast<SNode*>(pSource));
    return false;
  }
  pOp->operatorType = QUERY_NODE_PHYSICAL_PLAN_EXCHANGE;
  pOp->pPhyNode = reinterpret_cast<SPhysiNode*>(*ppNode);
  return true;
}

struct VirtualBatchPlanFixture {
  SExecTaskInfo*         task = nullptr;
  SStreamRuntimeInfo     runtime = {};
  SSubplan               subplan = {};
  SMsgCb                 msgCb = {};
  SVirtualScanPhysiNode* scan = nullptr;
  SOperatorInfo*         host = nullptr;
  SAggPhysiNode*         agg = nullptr;
  SDynQueryCtrlPhysiNode* dyn = nullptr;
  SExchangePhysiNode*    exchange = nullptr;
  SExchangePhysiNode*    tagExchange = nullptr;
  SOperatorInfo          root = {};
  SOperatorInfo          dynOp = {};
  SOperatorInfo          exchangeOp = {};
  SOperatorInfo          tagExchangeOp = {};
  SOperatorInfo*         rootChildren[1] = {};
  SOperatorInfo*         dynChildren[2] = {};
  SOperatorInfo*         hostChildren[1] = {};

  bool init(int8_t alignMethod, bool withBoundedPrev = false) {
    if (fmFuncMgtInit() != TSDB_CODE_SUCCESS) return false;
    SStorageAPI storage = {};
    if (doCreateTask(1, 1, 1, OPTR_EXEC_MODEL_STREAM, &storage, &task) != TSDB_CODE_SUCCESS) return false;
    task->pStreamRuntimeInfo = &runtime;
    task->pSubplan = &subplan;
    msgCb.clientRpc = reinterpret_cast<void*>(1);
    task->pMsgCb = &msgCb;
    if (nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN, reinterpret_cast<SNode**>(&scan)) !=
        TSDB_CODE_SUCCESS) {
      return false;
    }
    scan->scan.node.inputTsOrder = scan->scan.node.outputTsOrder = ORDER_ASC;
    std::vector<std::pair<int8_t, int32_t>> outputSlots = {
        {TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t)},
        {TSDB_DATA_TYPE_BIGINT, sizeof(int64_t)},
        {TSDB_DATA_TYPE_BIGINT, sizeof(int64_t)},
    };
    if (withBoundedPrev) outputSlots.push_back({TSDB_DATA_TYPE_BIGINT, sizeof(int64_t)});
    if (!makeBlockDesc(outputSlots, &scan->scan.node.pOutputDataBlockDesc)) {
      return false;
    }
    for (int32_t i = 0; i < 3; ++i) {
      int8_t       type = i == 0 ? TSDB_DATA_TYPE_TIMESTAMP : TSDB_DATA_TYPE_BIGINT;
      col_id_t     colId = i == 0 ? PRIMARYKEY_TIMESTAMP_COL_ID : 2;
      const char*  name = i == 0 ? "ts" : (i == 1 ? "v" : "v_prev");
      SColumnNode* pCol = makeColumnNode(i, colId, name, type, sizeof(int64_t), i == 0);
      if (pCol == nullptr) return false;
      pCol->hasRef = i > 0;
      if (nodesListMakeStrictAppend(&scan->pTargets, reinterpret_cast<SNode*>(pCol)) != TSDB_CODE_SUCCESS) {
        return false;
      }
      SNode* pCopy = nullptr;
      if (nodesCloneNode(reinterpret_cast<SNode*>(pCol), &pCopy) != TSDB_CODE_SUCCESS) return false;
      if (i < 2) {
        if (nodesListMakeStrictAppend(&scan->scan.pScanCols, pCopy) != TSDB_CODE_SUCCESS) return false;
      } else {
        reinterpret_cast<SColumnNode*>(pCopy)->alignMethod = alignMethod;
        if (nodesListMakeStrictAppend(&scan->pAlignCols, pCopy) != TSDB_CODE_SUCCESS) return false;
      }
    }
    if (withBoundedPrev) {
      SColumnNode* pBounded = makeColumnNode(3, 2, "v_prev_bounded", TSDB_DATA_TYPE_BIGINT, sizeof(int64_t), false);
      if (pBounded == nullptr) return false;
      pBounded->hasRef = true;
      if (nodesListMakeStrictAppend(&scan->pTargets, reinterpret_cast<SNode*>(pBounded)) != TSDB_CODE_SUCCESS) {
        return false;
      }
      SNode* pCopy = nullptr;
      if (nodesCloneNode(reinterpret_cast<SNode*>(pBounded), &pCopy) != TSDB_CODE_SUCCESS) return false;
      auto* pAlign = reinterpret_cast<SColumnNode*>(pCopy);
      pAlign->alignMethod = ALIGN_METHOD_PREV;
      pAlign->alignHasSpan = true;
      pAlign->alignSpanValue = 150;
      pAlign->alignSpanUnit = TIME_UNIT_MILLISECOND;
      if (nodesListMakeStrictAppend(&scan->pAlignCols, pCopy) != TSDB_CODE_SUCCESS) return false;
    }
    if (createVirtualTableMergeOperatorInfo(nullptr, 0, scan, task, &host) != TSDB_CODE_SUCCESS) return false;
    if (nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_HASH_AGG, reinterpret_cast<SNode**>(&agg)) != TSDB_CODE_SUCCESS) {
      return false;
    }
    agg->node.inputTsOrder = agg->node.outputTsOrder = ORDER_ASC;
    root.operatorType = QUERY_NODE_PHYSICAL_PLAN_HASH_AGG;
    root.pPhyNode = reinterpret_cast<SPhysiNode*>(agg);
    if (nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL, reinterpret_cast<SNode**>(&dyn)) !=
        TSDB_CODE_SUCCESS) {
      return false;
    }
    dyn->qType = DYN_QTYPE_VTB_SCAN;
    dynOp.operatorType = QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL;
    dynOp.pPhyNode = reinterpret_cast<SPhysiNode*>(dyn);
    dynChildren[0] = host;
    dynOp.pDownstream = dynChildren;
    dynOp.numOfDownstream = 2;
    dynOp.numOfRealDownstream = 2;
    rootChildren[0] = &dynOp;
    root.pDownstream = rootChildren;
    root.numOfDownstream = 1;
    root.numOfRealDownstream = 1;
    if (!makeStreamExchange(&exchange, &exchangeOp)) return false;
    if (!makeStreamExchange(&tagExchange, &tagExchangeOp, false, true)) return false;
    dynChildren[1] = &tagExchangeOp;
    hostChildren[0] = &exchangeOp;
    host->pDownstream = hostChildren;
    host->numOfDownstream = 1;
    host->numOfRealDownstream = 1;
    task->pRoot = &root;
    return true;
  }

  void cleanup() {
    if (host != nullptr) {
      host->pDownstream = nullptr;
      host->numOfDownstream = 0;
      host->numOfRealDownstream = 0;
      destroyOperator(host);
      host = nullptr;
    }
    if (exchange != nullptr) {
      nodesDestroyNode(reinterpret_cast<SNode*>(exchange));
      exchange = nullptr;
    }
    if (tagExchange != nullptr) {
      nodesDestroyNode(reinterpret_cast<SNode*>(tagExchange));
      tagExchange = nullptr;
    }
    if (dyn != nullptr) {
      nodesDestroyNode(reinterpret_cast<SNode*>(dyn));
      dyn = nullptr;
    }
    if (agg != nullptr) {
      nodesDestroyNode(reinterpret_cast<SNode*>(agg));
      agg = nullptr;
    }
    if (scan != nullptr) {
      nodesDestroyNode(reinterpret_cast<SNode*>(scan));
      scan = nullptr;
    }
    if (task != nullptr) {
      task->pRoot = nullptr;
      task->pSubplan = nullptr;
      doDestroyTask(task);
      task = nullptr;
    }
  }
};

TEST(StreamTimeAlignBatchPlanTest, AcceptsVirtualScanPlanWithExactWindowBounds) {
  VirtualBatchPlanFixture fixture;
  ASSERT_TRUE(fixture.init(ALIGN_METHOD_PREV));
  fixture.scan->scan.node.pConditions = reinterpret_cast<SNode*>(makeWindowRangeCondition());
  ASSERT_NE(fixture.scan->scan.node.pConditions, nullptr);
  EXPECT_TRUE(streamTimeAlignBatchPlanEligible(fixture.task));
  EXPECT_EQ(fixture.task->timeAlignBatchHost, fixture.host);
  EXPECT_FALSE(fixture.task->timeAlignBatchSuperTable);
  EXPECT_TRUE(streamTimeAlignBatchRequestEligible(fixture.task));
  EXPECT_EQ(fixture.dynOp.numOfDownstream, 2);
  EXPECT_EQ(fixture.tagExchange->pSrcEndPoints, nullptr);
  fixture.cleanup();
}

TEST(StreamTimeAlignBatchPlanTest, RejectsVirtualScanWindowBoundsOnlyBelowHost) {
  VirtualBatchPlanFixture fixture;
  ASSERT_TRUE(fixture.init(ALIGN_METHOD_PREV));
  fixture.exchange->node.pConditions = reinterpret_cast<SNode*>(makeWindowRangeCondition());
  ASSERT_NE(fixture.exchange->node.pConditions, nullptr);
  EXPECT_FALSE(streamTimeAlignBatchPlanEligible(fixture.task));
  EXPECT_EQ(fixture.task->timeAlignBatchHost, nullptr);
  fixture.cleanup();
}

TEST(StreamTimeAlignBatchPlanTest, RejectsForbiddenPreviousWindowPlaceholder) {
  VirtualBatchPlanFixture fixture;
  ASSERT_TRUE(fixture.init(ALIGN_METHOD_PREV));
  fixture.scan->scan.node.pConditions = reinterpret_cast<SNode*>(makeWindowRangeCondition());
  SFunctionNode* pForbidden = nullptr;
  ASSERT_EQ(nodesMakeNode(QUERY_NODE_FUNCTION, reinterpret_cast<SNode**>(&pForbidden)), TSDB_CODE_SUCCESS);
  tstrncpy(pForbidden->functionName, "_tprev_ts", sizeof(pForbidden->functionName));
  ASSERT_EQ(nodesListMakeStrictAppend(&fixture.agg->pExprs, reinterpret_cast<SNode*>(pForbidden)), TSDB_CODE_SUCCESS);
  EXPECT_FALSE(streamTimeAlignBatchPlanEligible(fixture.task));
  fixture.cleanup();
}

TEST(StreamTimeAlignBatchPlanTest, RejectsVirtualScanNextAlignment) {
  VirtualBatchPlanFixture fixture;
  ASSERT_TRUE(fixture.init(ALIGN_METHOD_NEXT));
  fixture.scan->scan.node.pConditions = reinterpret_cast<SNode*>(makeWindowRangeCondition());
  EXPECT_FALSE(streamTimeAlignBatchPlanEligible(fixture.task));
  fixture.cleanup();
}

TEST(StreamTimeAlignBatchPlanTest, RejectsDynTagRefState) {
  VirtualBatchPlanFixture fixture;
  ASSERT_TRUE(fixture.init(ALIGN_METHOD_PREV));
  fixture.scan->scan.node.pConditions = reinterpret_cast<SNode*>(makeWindowRangeCondition());
  fixture.dyn->vtbScan.hasLocalTag = true;
  EXPECT_FALSE(streamTimeAlignBatchPlanEligible(fixture.task));
  fixture.cleanup();
}

TEST(StreamTimeAlignBatchPlanTest, RejectsVirtualSuperTableDynScan) {
  VirtualBatchPlanFixture fixture;
  ASSERT_TRUE(fixture.init(ALIGN_METHOD_PREV));
  fixture.scan->scan.node.pConditions = reinterpret_cast<SNode*>(makeWindowRangeCondition());
  fixture.dyn->vtbScan.isSuperTable = true;
  EXPECT_FALSE(streamTimeAlignBatchPlanEligible(fixture.task));
  EXPECT_EQ(fixture.task->timeAlignBatchHost, nullptr);
  fixture.cleanup();
}

TEST(StreamTimeAlignBatchPlanTest, AcceptsFixedTbnameVirtualSuperTableDynScan) {
  VirtualBatchPlanFixture fixture;
  ASSERT_TRUE(fixture.init(ALIGN_METHOD_PREV));
  fixture.scan->scan.node.pConditions = reinterpret_cast<SNode*>(makeWindowRangeCondition());
  fixture.dyn->vtbScan.isSuperTable = true;
  fixture.dyn->dynTbname = true;
  ASSERT_TRUE(streamTimeAlignBatchPlanEligible(fixture.task));
  EXPECT_TRUE(fixture.task->timeAlignBatchSuperTable);

  fixture.runtime.funcInfo.stbPartByTbname = 1;
  SStreamGroupValue tbname = {};
  tbname.isTbname = true;
  tbname.uid = 42;
  tbname.vgId = 3;
  SArray* pPartColVals = taosArrayInit(1, sizeof(SStreamGroupValue));
  ASSERT_NE(pPartColVals, nullptr);
  ASSERT_NE(taosArrayPush(pPartColVals, &tbname), nullptr);
  fixture.runtime.funcInfo.pStreamPartColVals = pPartColVals;
  EXPECT_TRUE(streamTimeAlignBatchRequestEligible(fixture.task));

  taosArrayDestroy(pPartColVals);
  fixture.runtime.funcInfo.pStreamPartColVals = nullptr;
  fixture.cleanup();
}

TEST(StreamTimeAlignBatchPlanTest, RejectsVirtualSuperTableWithoutFixedTbname) {
  VirtualBatchPlanFixture fixture;
  ASSERT_TRUE(fixture.init(ALIGN_METHOD_PREV));
  fixture.scan->scan.node.pConditions = reinterpret_cast<SNode*>(makeWindowRangeCondition());
  fixture.dyn->vtbScan.isSuperTable = true;
  fixture.dyn->dynTbname = true;
  ASSERT_TRUE(streamTimeAlignBatchPlanEligible(fixture.task));
  EXPECT_FALSE(streamTimeAlignBatchRequestEligible(fixture.task));

  fixture.runtime.funcInfo.stbPartByTbname = 1;
  SArray* pPartColVals = taosArrayInit(2, sizeof(SStreamGroupValue));
  ASSERT_NE(pPartColVals, nullptr);
  fixture.runtime.funcInfo.pStreamPartColVals = pPartColVals;
  EXPECT_FALSE(streamTimeAlignBatchRequestEligible(fixture.task));

  SStreamGroupValue tbname = {};
  tbname.isTbname = true;
  tbname.isNull = true;
  tbname.uid = 42;
  ASSERT_NE(taosArrayPush(pPartColVals, &tbname), nullptr);
  EXPECT_FALSE(streamTimeAlignBatchRequestEligible(fixture.task));

  taosArrayClear(pPartColVals);
  tbname.isNull = false;
  tbname.uid = 0;
  ASSERT_NE(taosArrayPush(pPartColVals, &tbname), nullptr);
  EXPECT_FALSE(streamTimeAlignBatchRequestEligible(fixture.task));

  taosArrayClear(pPartColVals);
  tbname.uid = 42;
  ASSERT_NE(taosArrayPush(pPartColVals, &tbname), nullptr);
  ASSERT_NE(taosArrayPush(pPartColVals, &tbname), nullptr);
  EXPECT_FALSE(streamTimeAlignBatchRequestEligible(fixture.task));

  taosArrayClear(pPartColVals);
  ASSERT_NE(taosArrayPush(pPartColVals, &tbname), nullptr);
  EXPECT_TRUE(streamTimeAlignBatchRequestEligible(fixture.task));
  fixture.runtime.funcInfo.stbPartByTbname = 0;
  EXPECT_FALSE(streamTimeAlignBatchRequestEligible(fixture.task));
  fixture.runtime.funcInfo.stbPartByTbname = 1;
  fixture.runtime.funcInfo.isMultiGroupCalc = 1;
  EXPECT_FALSE(streamTimeAlignBatchRequestEligible(fixture.task));

  taosArrayDestroy(pPartColVals);
  fixture.runtime.funcInfo.pStreamPartColVals = nullptr;
  fixture.cleanup();
}

TEST(StreamTimeAlignBatchPlanTest, RejectsAllTimeBoundedPrevWithoutOpenEndedSeed) {
  VirtualBatchPlanFixture fixture;
  ASSERT_TRUE(fixture.init(ALIGN_METHOD_PREV));
  fixture.scan->scan.node.pConditions = reinterpret_cast<SNode*>(makeWindowRangeCondition());
  SNode* pNode = nullptr;
  FOREACH(pNode, fixture.scan->pAlignCols) {
    reinterpret_cast<SColumnNode*>(pNode)->alignHasSpan = true;
  }
  EXPECT_FALSE(streamTimeAlignBatchPlanEligible(fixture.task));
  EXPECT_EQ(fixture.task->timeAlignBatchHost, nullptr);
  fixture.cleanup();
}

TEST(StreamTimeAlignBatchPlanTest, RejectsLocalBlockExchange) {
  VirtualBatchPlanFixture fixture;
  ASSERT_TRUE(fixture.init(ALIGN_METHOD_PREV));
  fixture.scan->scan.node.pConditions = reinterpret_cast<SNode*>(makeWindowRangeCondition());
  auto* pSource = reinterpret_cast<SDownstreamSourceNode*>(nodesListGetNode(fixture.exchange->pSrcEndPoints, 0));
  ASSERT_NE(pSource, nullptr);
  pSource->localExec = true;
  EXPECT_FALSE(streamTimeAlignBatchPlanEligible(fixture.task));
  fixture.cleanup();
}

struct BlockFeedContext {
  std::vector<SSDataBlock*> blocks;
  size_t                    next = 0;
};

int32_t feedNextBlock(SOperatorInfo* pOperator, SSDataBlock** ppBlock) {
  auto* pCtx = pOperator->pOperatorGetParam == nullptr
                   ? nullptr
                   : static_cast<BlockFeedContext*>(pOperator->pOperatorGetParam->value);
  if (pCtx == nullptr || ppBlock == nullptr) return TSDB_CODE_INVALID_PARA;
  *ppBlock = pCtx->next < pCtx->blocks.size() ? pCtx->blocks[pCtx->next++] : nullptr;
  return TSDB_CODE_SUCCESS;
}

int32_t openFeedOperator(SOperatorInfo*) { return TSDB_CODE_SUCCESS; }

struct TempSpaceGuard {
  char       savedPath[PATH_MAX] = {0};
  SDiskSpace savedTempSpace = {};

  TempSpaceGuard() {
    tstrncpy(savedPath, tsTempDir, sizeof(savedPath));
    savedTempSpace = tsTempSpace;
    tstrncpy(tsTempDir, testing::TempDir().c_str(), PATH_MAX);
    if (osUpdate() != TSDB_CODE_SUCCESS) {
      tstrncpy(tsTempDir, savedPath, PATH_MAX);
      tsTempSpace = savedTempSpace;
      throw std::runtime_error("failed to refresh temporary-directory space");
    }
  }

  ~TempSpaceGuard() {
    tstrncpy(tsTempDir, savedPath, PATH_MAX);
    tsTempSpace = savedTempSpace;
  }
};

TEST(StreamTimeAlignBatchExecutorTest, VirtualHostSlicesWindowsAndCarriesPrevState) {
  TempSpaceGuard tempSpace;
  VirtualBatchPlanFixture fixture;
  ASSERT_TRUE(fixture.init(ALIGN_METHOD_PREV, true));
  fixture.scan->scan.node.pConditions = reinterpret_cast<SNode*>(makeWindowRangeCondition());
  SSDataBlock* pInput1 = makeNullableTimestampValueBlock({100, 200}, {0, 5}, {true, false});
  SSDataBlock* pInput2 = makeNullableTimestampValueBlock({300, 400}, {0, 0}, {true, true});
  ASSERT_NE(pInput1, nullptr);
  ASSERT_NE(pInput2, nullptr);
  pInput1->info.id.uid = 1;
  pInput2->info.id.uid = 1;
  BlockFeedContext feed = {};
  feed.blocks.push_back(pInput1);
  feed.blocks.push_back(pInput2);
  SExchangeInfo exchangeInfo = {};
  exchangeInfo.pDummyBlock = createDataBlockFromDescNode(fixture.scan->scan.node.pOutputDataBlockDesc);
  ASSERT_NE(exchangeInfo.pDummyBlock, nullptr);
  SOperatorParam feedParam = {};
  feedParam.value = &feed;
  fixture.exchangeOp.info = &exchangeInfo;
  fixture.exchangeOp.pTaskInfo = fixture.task;
  fixture.exchangeOp.pOperatorGetParam = &feedParam;
  fixture.exchangeOp.fpSet._openFn = openFeedOperator;
  fixture.exchangeOp.fpSet.getNextFn = feedNextBlock;

  SArray* params = taosArrayInit(4, sizeof(SSTriggerCalcParam));
  ASSERT_NE(params, nullptr);
  for (int64_t ts : {100, 200, 300, 400}) {
    SSTriggerCalcParam param = {};
    param.wstart = param.wend = ts;
    ASSERT_NE(taosArrayPush(params, &param), nullptr);
  }
  fixture.runtime.funcInfo.pStreamPesudoFuncVals = params;
  fixture.task->pRoot = fixture.host;
  fixture.task->timeAlignBatchSafe = true;
  fixture.task->timeAlignBatchHost = fixture.host;
  // Force 100/200 and 300/400 through separate merge and applyTimeAlign calls.
  fixture.host->resultInfo.capacity = 2;
  ASSERT_EQ(qStreamTimeAlignBatchBegin(fixture.task, 0, 4), TSDB_CODE_SUCCESS);

  std::vector<bool> nullValues;
  std::vector<bool> boundedNullValues;
  std::vector<int64_t> values;
  for (int32_t win = 0; win < 4; ++win) {
    if (win > 0) ASSERT_EQ(qStreamTimeAlignBatchAdvance(fixture.task, win), TSDB_CODE_SUCCESS);
    while (true) {
      SSDataBlock* pOut = nullptr;
      bool         finished = false;
      ASSERT_EQ(streamExecuteTask(fixture.task, &pOut, &finished), TSDB_CODE_SUCCESS);
      if (pOut != nullptr) {
        ASSERT_EQ(pOut->info.rows, 1);
        const auto* pValue = static_cast<const SColumnInfoData*>(taosArrayGet(pOut->pDataBlock, 2));
        ASSERT_NE(pValue, nullptr);
        nullValues.push_back(colDataIsNull_s(pValue, 0));
        if (!nullValues.back()) {
          values.push_back(*reinterpret_cast<const int64_t*>(colDataGetData(pValue, 0)));
        }
        const auto* pBounded = static_cast<const SColumnInfoData*>(taosArrayGet(pOut->pDataBlock, 3));
        ASSERT_NE(pBounded, nullptr);
        boundedNullValues.push_back(colDataIsNull_s(pBounded, 0));
        if (!boundedNullValues.back()) {
          EXPECT_EQ(*reinterpret_cast<const int64_t*>(colDataGetData(pBounded, 0)), 5);
        }
      }
      if (finished) break;
    }
    EXPECT_EQ(virtualScanTimeAlignBatchHasCarry(fixture.host), win < 3);
  }
  qStreamTimeAlignBatchEnd(fixture.task);
  ASSERT_EQ(nullValues.size(), 4u);
  EXPECT_TRUE(nullValues[0]);
  EXPECT_FALSE(nullValues[1]);
  EXPECT_FALSE(nullValues[2]);
  EXPECT_FALSE(nullValues[3]);
  ASSERT_EQ(values.size(), 3u);
  EXPECT_EQ(values, (std::vector<int64_t>{5, 5, 5}));
  ASSERT_EQ(boundedNullValues.size(), 4u);
  EXPECT_TRUE(boundedNullValues[0]);
  EXPECT_FALSE(boundedNullValues[1]);
  EXPECT_FALSE(boundedNullValues[2]);
  EXPECT_TRUE(boundedNullValues[3]);

  auto runSegment = [&](SSDataBlock* pInput, std::initializer_list<int64_t> timestamps, bool hasSeed) {
    fixture.exchangeOp.pOperatorGetParam = nullptr;
    ASSERT_EQ(streamClearStatesForOperators(fixture.task), TSDB_CODE_SUCCESS);
    feed.blocks = {pInput};
    feed.next = 0;
    fixture.exchangeOp.pOperatorGetParam = &feedParam;
    taosArrayClear(params);
    for (int64_t ts : timestamps) {
      SSTriggerCalcParam param = {};
      param.wstart = param.wend = ts;
      ASSERT_NE(taosArrayPush(params, &param), nullptr);
    }
    const int32_t windowCount = static_cast<int32_t>(timestamps.size());
    ASSERT_EQ(qStreamTimeAlignBatchBegin(fixture.task, 0, windowCount), TSDB_CODE_SUCCESS);
    int32_t outputRows = 0;
    for (int32_t win = 0; win < windowCount; ++win) {
      if (win > 0) ASSERT_EQ(qStreamTimeAlignBatchAdvance(fixture.task, win), TSDB_CODE_SUCCESS);
      while (true) {
        SSDataBlock* pOut = nullptr;
        bool         finished = false;
        ASSERT_EQ(streamExecuteTask(fixture.task, &pOut, &finished), TSDB_CODE_SUCCESS);
        if (pOut != nullptr) {
          ASSERT_EQ(pOut->info.rows, 1);
          ++outputRows;
          for (int32_t slot : {2, 3}) {
            const auto* pValue = static_cast<const SColumnInfoData*>(taosArrayGet(pOut->pDataBlock, slot));
            ASSERT_NE(pValue, nullptr);
            if (hasSeed) {
              ASSERT_FALSE(colDataIsNull_s(pValue, 0));
              EXPECT_EQ(*reinterpret_cast<const int64_t*>(colDataGetData(pValue, 0)), 9);
            } else {
              EXPECT_TRUE(colDataIsNull_s(pValue, 0));
            }
          }
        }
        if (finished) break;
      }
    }
    EXPECT_EQ(outputRows, windowCount);
    qStreamTimeAlignBatchEnd(fixture.task);
  };

  SSDataBlock* pNewSeed = makeNullableTimestampValueBlock({499, 500, 600}, {9, 0, 0}, {false, true, true});
  ASSERT_NE(pNewSeed, nullptr);
  pNewSeed->info.id.uid = 1;
  runSegment(pNewSeed, {500, 600}, true);
  blockDataDestroy(pNewSeed);

  SSDataBlock* pNoSeed = makeNullableTimestampValueBlock({700, 800}, {0, 0}, {true, true});
  ASSERT_NE(pNoSeed, nullptr);
  pNoSeed->info.id.uid = 1;
  runSegment(pNoSeed, {700, 800}, false);
  blockDataDestroy(pNoSeed);

  blockDataDestroy(pInput1);
  blockDataDestroy(pInput2);
  blockDataDestroy(exchangeInfo.pDummyBlock);
  fixture.exchangeOp.pOperatorGetParam = nullptr;
  taosArrayDestroy(params);
  fixture.cleanup();
}

int32_t countOperatorReset(SOperatorInfo* pOperator) {
  if (pOperator != nullptr && pOperator->info != nullptr) {
    ++*static_cast<int32_t*>(pOperator->info);
  }
  return TSDB_CODE_SUCCESS;
}

TEST(StreamTimeAlignBatchExecutorTest, AdvanceResetsOnlyOperatorsAboveHost) {
  SExecTaskInfo task = {};
  SStreamRuntimeInfo runtime = {};
  SOperatorInfo root = {};
  SOperatorInfo dyn = {};
  SOperatorInfo midAgg = {};
  SOperatorInfo host = {};
  SOperatorInfo exchange = {};
  SOperatorInfo tagExchange = {};
  SOperatorInfo* rootChildren[] = {&dyn};
  SOperatorInfo* dynChildren[] = {&midAgg, &tagExchange};
  SOperatorInfo* aggChildren[] = {&host};
  SOperatorInfo* hostChildren[] = {&exchange};
  int32_t rootResets = 0;
  int32_t dynResets = 0;
  int32_t aggResets = 0;
  int32_t hostResets = 0;
  int32_t exchangeResets = 0;
  int32_t tagExchangeResets = 0;

  root.operatorType = QUERY_NODE_PHYSICAL_PLAN_HASH_AGG;
  root.fpSet.resetStateFn = countOperatorReset;
  root.info = &rootResets;
  root.pDownstream = rootChildren;
  root.numOfDownstream = 1;
  dyn.operatorType = QUERY_NODE_PHYSICAL_PLAN_DYN_QUERY_CTRL;
  dyn.fpSet.resetStateFn = countOperatorReset;
  dyn.info = &dynResets;
  dyn.pDownstream = dynChildren;
  dyn.numOfDownstream = 2;
  midAgg.operatorType = QUERY_NODE_PHYSICAL_PLAN_HASH_AGG;
  midAgg.fpSet.resetStateFn = countOperatorReset;
  midAgg.info = &aggResets;
  midAgg.pDownstream = aggChildren;
  midAgg.numOfDownstream = 1;
  host.operatorType = QUERY_NODE_PHYSICAL_PLAN_VIRTUAL_TABLE_SCAN;
  host.fpSet.resetStateFn = countOperatorReset;
  host.info = &hostResets;
  host.pDownstream = hostChildren;
  host.numOfDownstream = 1;
  exchange.operatorType = QUERY_NODE_PHYSICAL_PLAN_EXCHANGE;
  exchange.fpSet.resetStateFn = countOperatorReset;
  exchange.info = &exchangeResets;
  tagExchange.operatorType = QUERY_NODE_PHYSICAL_PLAN_EXCHANGE;
  tagExchange.fpSet.resetStateFn = countOperatorReset;
  tagExchange.info = &tagExchangeResets;

  SArray* params = taosArrayInit(2, sizeof(SSTriggerCalcParam));
  ASSERT_NE(params, nullptr);
  for (int64_t ts : {100, 200}) {
    SSTriggerCalcParam param = {};
    param.wstart = param.wend = ts;
    ASSERT_NE(taosArrayPush(params, &param), nullptr);
  }
  runtime.funcInfo.pStreamPesudoFuncVals = params;
  runtime.funcInfo.statementTimeNs = 123;
  task.pRoot = &root;
  task.pStreamRuntimeInfo = &runtime;
  task.timeAlignBatchSafe = true;
  task.timeAlignBatchHost = &host;

  ASSERT_EQ(qStreamTimeAlignBatchBegin(&task, 0, 2), TSDB_CODE_SUCCESS);
  ASSERT_EQ(qStreamTimeAlignBatchAdvance(&task, 1), TSDB_CODE_SUCCESS);
  EXPECT_EQ(rootResets, 1);
  EXPECT_EQ(dynResets, 0);
  EXPECT_EQ(aggResets, 1);
  EXPECT_EQ(hostResets, 0);
  EXPECT_EQ(exchangeResets, 0);
  EXPECT_EQ(tagExchangeResets, 1);
  EXPECT_EQ(runtime.funcInfo.curIdx, 1);
  EXPECT_EQ(runtime.funcInfo.curOutIdx, 1);
  EXPECT_EQ(runtime.funcInfo.statementTimeNs, 0);
  EXPECT_EQ(runtime.timeAlignStats.batchSegmentCount, 1u);
  EXPECT_EQ(runtime.timeAlignStats.batchSelectedWindowCount, 2u);

  host.info = nullptr;  // The reset counter is not a real SVirtualScanMergeOperatorInfo.
  qStreamTimeAlignBatchEnd(&task);
  EXPECT_FALSE(task.timeAlignBatchActive);
  taosArrayDestroy(params);
}

}  // namespace

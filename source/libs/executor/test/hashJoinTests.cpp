/*
 * Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

#include <algorithm>
#include <csetjmp>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "executor.h"
#include "executorInt.h"
#include "hashjoin.h"
#include "operator.h"
#include "os.h"
#include "querytask.h"
#include "stub.h"
#include "tdatablock.h"

extern "C" int32_t hJoinLaunchPrimExpr(SSDataBlock* pBlock, SHJoinTableCtx* pTable, int32_t startIdx, int32_t endIdx);

namespace {

constexpr int32_t HJT_LEFT_BLK_ID = 0;
constexpr int32_t HJT_RIGHT_BLK_ID = 1;
constexpr int32_t HJT_RES_BLK_ID = 2;
constexpr int32_t HJT_TS_SLOT = 0;
constexpr int32_t HJT_KEY_SLOT = 1;
constexpr int32_t HJT_VAL_SLOT = 2;
constexpr int32_t HJT_COL_NUM = 3;
constexpr int32_t HJT_VARCHAR_BYTES = VARSTR_HEADER_SIZE + 1;
constexpr int32_t HJT_WIDE_KEY_BYTES = VARSTR_HEADER_SIZE + 16 * 1024;

int32_t hjtColTypes[HJT_COL_NUM] = {TSDB_DATA_TYPE_TIMESTAMP, TSDB_DATA_TYPE_INT, TSDB_DATA_TYPE_INT};

typedef struct {
  int64_t ts;
  int32_t key;
  int32_t value;
  bool    keyNull;
} SHjtRow;

typedef struct {
  std::vector<SSDataBlock*> blocks;
  int32_t                   nextBlock;
  int32_t                   failAtBlock;
  int32_t                   failCode;
} SHjtSourceInfo;

void hjtDestroySource(void* param) {
  SHjtSourceInfo* pInfo = static_cast<SHjtSourceInfo*>(param);
  if (pInfo == nullptr) {
    return;
  }

  for (SSDataBlock* pBlock : pInfo->blocks) {
    blockDataDestroy(pBlock);
  }

  delete pInfo;
}

int32_t hjtSourceNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  SHjtSourceInfo* pInfo = static_cast<SHjtSourceInfo*>(pOperator->info);
  if (pInfo->failAtBlock >= 0 && pInfo->nextBlock == pInfo->failAtBlock) {
    *ppRes = nullptr;
    return pInfo->failCode;
  }

  if (pInfo->nextBlock >= static_cast<int32_t>(pInfo->blocks.size())) {
    setOperatorCompleted(pOperator);
    *ppRes = nullptr;
    return TSDB_CODE_SUCCESS;
  }

  *ppRes = pInfo->blocks[pInfo->nextBlock++];
  return TSDB_CODE_SUCCESS;
}

SSDataBlock* hjtCreateBlock(int32_t blockId, const std::vector<SHjtRow>& rows,
                            int32_t varcharKeyBytes) {
  SSDataBlock* pBlock = nullptr;
  int32_t code = createDataBlock(&pBlock);
  if (code != TSDB_CODE_SUCCESS || pBlock == nullptr) {
    ADD_FAILURE() << "createDataBlock failed, code=" << code;
    return nullptr;
  }
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> block(pBlock, blockDataDestroy);

  pBlock->info.id.blockId = blockId;
  pBlock->info.calWin.skey = INT64_MIN;
  pBlock->info.calWin.ekey = INT64_MAX;
  pBlock->info.watermark = INT64_MIN;

  for (int32_t i = 0; i < HJT_COL_NUM; ++i) {
    const bool varcharKey = varcharKeyBytes > 0 && i == HJT_KEY_SLOT;
    const int32_t type = varcharKey ? TSDB_DATA_TYPE_VARCHAR : hjtColTypes[i];
    const int32_t bytes =
        varcharKey ? varcharKeyBytes : tDataTypes[type].bytes;
    SColumnInfoData col = createColumnInfoData(type, bytes, i);
    code = blockDataAppendColInfo(pBlock, &col);
    if (code != TSDB_CODE_SUCCESS) {
      ADD_FAILURE() << "blockDataAppendColInfo failed, code=" << code;
      return nullptr;
    }
  }

  code = blockDataEnsureCapacity(pBlock, rows.size());
  if (code != TSDB_CODE_SUCCESS) {
    ADD_FAILURE() << "blockDataEnsureCapacity failed, code=" << code;
    return nullptr;
  }

  SColumnInfoData* pTs = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, HJT_TS_SLOT));
  SColumnInfoData* pKey = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, HJT_KEY_SLOT));
  SColumnInfoData* pVal = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, HJT_VAL_SLOT));
  std::vector<char> varcharKey(varcharKeyBytes);
  for (const SHjtRow& row : rows) {
    EXPECT_EQ(colDataSetVal(pTs, pBlock->info.rows, reinterpret_cast<const char*>(&row.ts), false), TSDB_CODE_SUCCESS);
    if (varcharKeyBytes == 0) {
      const char* key = reinterpret_cast<const char*>(&row.key);
      EXPECT_EQ(colDataSetVal(pKey, pBlock->info.rows, key, row.keyNull),
                TSDB_CODE_SUCCESS);
    } else {
      const auto index = pBlock->info.rows;
      if (index > 0 && !row.keyNull && !rows[index - 1].keyNull &&
          row.key == rows[index - 1].key) {
        EXPECT_EQ(colDataReassignVal(pKey, index, index - 1, nullptr),
                  TSDB_CODE_SUCCESS);
      } else {
        const VarDataLenT len = varcharKeyBytes - VARSTR_HEADER_SIZE;
        memcpy(varcharKey.data(), &len, sizeof(len));
        std::fill(varcharKey.begin() + VARSTR_HEADER_SIZE, varcharKey.end(),
                  static_cast<char>(row.key));
        EXPECT_EQ(colDataSetVal(pKey, index, varcharKey.data(), row.keyNull),
                  TSDB_CODE_SUCCESS);
      }
    }
    EXPECT_EQ(colDataSetVal(pVal, pBlock->info.rows, reinterpret_cast<const char*>(&row.value), false),
              TSDB_CODE_SUCCESS);
    pBlock->info.rows++;
  }

  return block.release();
}

SOperatorInfo* hjtCreateSourceOperator(
    int32_t blockId, const std::vector<std::vector<SHjtRow>>& blocks,
    SExecTaskInfo* pTask, int32_t varcharKeyBytes = 0) {
  SOperatorInfo* pOperator = static_cast<SOperatorInfo*>(taosMemoryCalloc(1, sizeof(SOperatorInfo)));
  if (pOperator == nullptr) {
    ADD_FAILURE() << "alloc source operator failed";
    return nullptr;
  }

  auto freeOperator = [](SOperatorInfo* p) { taosMemoryFree(p); };
  std::unique_ptr<SOperatorInfo, decltype(freeOperator)> op(pOperator, freeOperator);
  std::unique_ptr<SHjtSourceInfo, decltype(&hjtDestroySource)> source(new SHjtSourceInfo(), hjtDestroySource);
  SHjtSourceInfo* pInfo = source.get();
  pInfo->blocks.reserve(blocks.size());
  pInfo->nextBlock = 0;
  pInfo->failAtBlock = -1;
  pInfo->failCode = TSDB_CODE_SUCCESS;
  for (const std::vector<SHjtRow>& rows : blocks) {
    SSDataBlock* pBlock = hjtCreateBlock(blockId, rows, varcharKeyBytes);
    if (pBlock == nullptr) return nullptr;
    pInfo->blocks.push_back(pBlock);
  }

  initOperatorCostInfo(pOperator);
  setOperatorInfo(pOperator, "HashJoinTestSource", QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE, false, OP_NOT_OPENED, pInfo,
                  pTask);
  pOperator->resultDataBlockId = blockId;
  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, hjtSourceNext, nullptr, hjtDestroySource, optrDefaultBufFn,
                                         nullptr, optrDefaultGetNextExtFn, nullptr);
  source.release();
  return op.release();
}

SOperatorInfo* hjtCreateFailingSourceOperator(int32_t blockId, const std::vector<std::vector<SHjtRow>>& blocks,
                                              SExecTaskInfo* pTask, int32_t failAtBlock, int32_t failCode) {
  SOperatorInfo* pOperator = hjtCreateSourceOperator(blockId, blocks, pTask);
  if (pOperator == nullptr) return nullptr;
  SHjtSourceInfo* pInfo = static_cast<SHjtSourceInfo*>(pOperator->info);
  pInfo->failAtBlock = failAtBlock;
  pInfo->failCode = failCode;
  return pOperator;
}

SColumnNode* hjtCreateColumn(int32_t blockId, int32_t slotId) {
  SColumnNode* pCol = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode**>(&pCol)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pCol, nullptr);
  pCol->dataBlockId = blockId;
  pCol->slotId = slotId;
  pCol->node.resType.type = hjtColTypes[slotId];
  pCol->node.resType.bytes = tDataTypes[hjtColTypes[slotId]].bytes;
  return pCol;
}

SColumnNode* hjtCreateResultColumn(int32_t slotId) {
  SColumnNode* pCol = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode**>(&pCol)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pCol, nullptr);
  pCol->dataBlockId = HJT_RES_BLK_ID;
  pCol->slotId = slotId;
  pCol->node.resType.type = hjtColTypes[slotId % HJT_COL_NUM];
  pCol->node.resType.bytes = tDataTypes[pCol->node.resType.type].bytes;
  return pCol;
}

SNode* hjtCreateResultEqualsCond(int32_t resultSlot, void* value) {
  SColumnNode* pCol = hjtCreateResultColumn(resultSlot);
  SValueNode* pVal = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_VALUE, reinterpret_cast<SNode**>(&pVal)),
            TSDB_CODE_SUCCESS);
  EXPECT_NE(pVal, nullptr);
  pVal->node.resType = pCol->node.resType;
  EXPECT_EQ(nodesSetValueNodeValue(pVal, value), TSDB_CODE_SUCCESS);
  pVal->translate = true;

  SOperatorNode* pOp = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_OPERATOR, reinterpret_cast<SNode**>(&pOp)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pOp, nullptr);
  pOp->opType = OP_TYPE_EQUAL;
  pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  pOp->pLeft = reinterpret_cast<SNode*>(pCol);
  pOp->pRight = reinterpret_cast<SNode*>(pVal);
  return reinterpret_cast<SNode*>(pOp);
}

SNode* hjtCreateRightValueEqualsCond(int32_t value) {
  return hjtCreateResultEqualsCond(HJT_COL_NUM + HJT_VAL_SLOT, &value);
}

void hjtAppendKey(SNodeList** ppList, int32_t blockId, int32_t slotId) {
  EXPECT_EQ(nodesListMakeStrictAppend(ppList, reinterpret_cast<SNode*>(hjtCreateColumn(blockId, slotId))),
            TSDB_CODE_SUCCESS);
}

void hjtAppendTarget(SHashJoinPhysiNode* pJoin, int32_t srcBlockId, int32_t srcSlotId, int32_t dstSlotId) {
  STargetNode* pTarget = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_TARGET, reinterpret_cast<SNode**>(&pTarget)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pTarget, nullptr);

  pTarget->dataBlockId = HJT_RES_BLK_ID;
  pTarget->slotId = dstSlotId;
  pTarget->pExpr = reinterpret_cast<SNode*>(hjtCreateColumn(srcBlockId, srcSlotId));

  EXPECT_EQ(nodesListMakeStrictAppend(&pJoin->pTargets, reinterpret_cast<SNode*>(pTarget)), TSDB_CODE_SUCCESS);
}

void hjtCreateOutputDesc(SHashJoinPhysiNode* pJoin) {
  SDataBlockDescNode* pDesc = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_DATABLOCK_DESC, reinterpret_cast<SNode**>(&pDesc)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pDesc, nullptr);
  pDesc->dataBlockId = HJT_RES_BLK_ID;

  int32_t totalRowSize = 0;
  for (int32_t i = 0; i < HJT_COL_NUM * 2; ++i) {
    int32_t srcSlot = i % HJT_COL_NUM;
    SSlotDescNode* pSlot = nullptr;
    EXPECT_EQ(nodesMakeNode(QUERY_NODE_SLOT_DESC, reinterpret_cast<SNode**>(&pSlot)), TSDB_CODE_SUCCESS);
    EXPECT_NE(pSlot, nullptr);
    pSlot->slotId = i;
    pSlot->dataType.type = hjtColTypes[srcSlot];
    pSlot->dataType.bytes = tDataTypes[hjtColTypes[srcSlot]].bytes;
    totalRowSize += pSlot->dataType.bytes;
    EXPECT_EQ(nodesListMakeStrictAppend(&pDesc->pSlots, reinterpret_cast<SNode*>(pSlot)), TSDB_CODE_SUCCESS);
  }

  pDesc->totalRowSize = totalRowSize;
  pDesc->outputRowSize = totalRowSize;
  pJoin->node.pOutputDataBlockDesc = pDesc;
}

SHashJoinPhysiNode* hjtCreateJoinNode(ENodeType nodeType, EJoinType joinType, EJoinSubType subType) {
  SHashJoinPhysiNode* pJoin = nullptr;
  EXPECT_EQ(nodesMakeNode(nodeType, reinterpret_cast<SNode**>(&pJoin)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pJoin, nullptr);
  if (pJoin == nullptr) return nullptr;

  pJoin->joinType = joinType;
  pJoin->subType = subType;
  int32_t dstSlot = 0;
  for (int32_t slot = 0; slot < HJT_COL_NUM; ++slot) {
    hjtAppendTarget(pJoin, HJT_LEFT_BLK_ID, slot, dstSlot++);
  }
  for (int32_t slot = 0; slot < HJT_COL_NUM; ++slot) {
    hjtAppendTarget(pJoin, HJT_RIGHT_BLK_ID, slot, dstSlot++);
  }
  hjtCreateOutputDesc(pJoin);

  return pJoin;
}

SThetaJoinPhysiNode* hjtCreateThetaJoinNode(EJoinType joinType, EJoinSubType subType) {
  auto* pJoin = hjtCreateJoinNode(QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN, joinType, subType);
  if (pJoin == nullptr) return nullptr;
  pJoin->leftPrimSlotId = HJT_LEFT_BLK_ID;
  pJoin->rightPrimSlotId = HJT_RIGHT_BLK_ID;
  return pJoin;
}

SHashJoinPhysiNode* hjtCreateHashJoinNode(EJoinType joinType, EJoinSubType subType, int64_t leftRows,
                                          int64_t rightRows, int64_t limit, int32_t keySlot = HJT_KEY_SLOT,
                                          bool secondKey = false) {
  auto* pJoin = hjtCreateJoinNode(QUERY_NODE_PHYSICAL_PLAN_HASH_JOIN, joinType, subType);
  if (pJoin == nullptr) return nullptr;
  pJoin->leftPrimSlotId = HJT_TS_SLOT;
  pJoin->rightPrimSlotId = HJT_TS_SLOT;
  pJoin->timeRange.skey = INT64_MIN;
  pJoin->timeRange.ekey = INT64_MAX;
  pJoin->inputStat[0].inputRowNum = leftRows;
  pJoin->inputStat[1].inputRowNum = rightRows;

  hjtAppendKey(&pJoin->pOnLeft, HJT_LEFT_BLK_ID, keySlot);
  hjtAppendKey(&pJoin->pOnRight, HJT_RIGHT_BLK_ID, keySlot);
  if (secondKey) {
    hjtAppendKey(&pJoin->pOnLeft, HJT_LEFT_BLK_ID, HJT_KEY_SLOT);
    hjtAppendKey(&pJoin->pOnRight, HJT_RIGHT_BLK_ID, HJT_KEY_SLOT);
  }

  if (limit > 0) {
    SLimitNode* pLimit = nullptr;
    EXPECT_EQ(nodesMakeNode(QUERY_NODE_LIMIT, reinterpret_cast<SNode**>(&pLimit)), TSDB_CODE_SUCCESS);
    EXPECT_NE(pLimit, nullptr);
    EXPECT_EQ(nodesMakeNode(QUERY_NODE_VALUE, reinterpret_cast<SNode**>(&pLimit->limit)), TSDB_CODE_SUCCESS);
    EXPECT_NE(pLimit->limit, nullptr);
    pLimit->limit->node.resType.type = TSDB_DATA_TYPE_BIGINT;
    pLimit->limit->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
    pLimit->limit->datum.i = limit;
    pJoin->node.pLimit = reinterpret_cast<SNode*>(pLimit);
  }

  return pJoin;
}

SExecTaskInfo* hjtCreateTaskInfo(const char* taskId) {
  size_t taskIdLen = strlen(taskId) + 1;
  SExecTaskInfo* pTask =
      static_cast<SExecTaskInfo*>(taosMemoryCalloc(1, sizeof(SExecTaskInfo) + taskIdLen));
  if (pTask == nullptr) {
    ADD_FAILURE() << "failed to allocate hash join test task";
    return nullptr;
  }
  pTask->id.str = reinterpret_cast<char*>(pTask + 1);
  memcpy(pTask->id.str, taskId, taskIdLen);
  return pTask;
}

std::string hjtCellToString(SSDataBlock* pBlock, int32_t slot, int32_t row) {
  SColumnInfoData* pCol = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, slot));
  if (pCol == nullptr) {
    return "NULL";
  }
  if (colDataIsNull_s(pCol, row)) {
    return "NULL";
  }

  const char* pData = colDataGetData(pCol, row);
  if (pData == nullptr) {
    return "NULL";
  }
  if (pCol->info.type == TSDB_DATA_TYPE_TIMESTAMP) {
    int64_t value = 0;
    memcpy(&value, pData, sizeof(value));
    return std::to_string(value);
  }
  if (pCol->info.type == TSDB_DATA_TYPE_VARCHAR) {
    VarDataLenT len = 0;
    memcpy(&len, pData, sizeof(len));
    return std::string(pData + VARSTR_HEADER_SIZE, len);
  }

  int32_t value = 0;
  memcpy(&value, pData, sizeof(value));
  return std::to_string(value);
}

std::string hjtRowToString(SSDataBlock* pBlock, int32_t row) {
  std::string value;
  for (int32_t slot = 0; slot < HJT_COL_NUM * 2; ++slot) {
    if (slot > 0) {
      value += "|";
    }
    value += hjtCellToString(pBlock, slot, row);
  }
  return value;
}

int32_t hjtGetNext(SOperatorInfo* op, SSDataBlock** result) {
  if (setjmp(op->pTaskInfo->env) == 0) {
    return op->fpSet.getNextFn(op, result);
  }
  ADD_FAILURE() << "unexpected longjmp, task code " << op->pTaskInfo->code;
  *result = nullptr;
  return op->pTaskInfo->code;
}

std::vector<std::string> hjtDrain(SOperatorInfo* pOperator, int32_t* pBlockNum) {
  constexpr int32_t kMaxResultBlocks = 10000;
  std::vector<std::string> rows;
  *pBlockNum = 0;

  while (true) {
    SSDataBlock* pBlock = nullptr;
    int32_t code = hjtGetNext(pOperator, &pBlock);
    EXPECT_EQ(code, TSDB_CODE_SUCCESS);
    if (code != TSDB_CODE_SUCCESS || pBlock == nullptr) {
      break;
    }

    if (++(*pBlockNum) > kMaxResultBlocks) {
      ADD_FAILURE() << "hash join did not finish within " << kMaxResultBlocks << " result blocks";
      return rows;
    }
    for (int32_t i = 0; i < pBlock->info.rows; ++i) {
      rows.push_back(hjtRowToString(pBlock, i));
    }
  }

  std::sort(rows.begin(), rows.end());
  return rows;
}

int64_t hjtCountRows(const std::vector<std::vector<SHjtRow>>& blocks) {
  int64_t rows = 0;
  for (const std::vector<SHjtRow>& block : blocks) {
    rows += block.size();
  }
  return rows;
}

std::vector<std::vector<SHjtRow>> hjtDefaultLeftBlocks() {
  return {{
      {1000, 1, 10, false},
      {1001, 1, 11, false},
      {1002, 2, 20, false},
      {1003, 0, 30, true},
  }};
}

std::vector<std::vector<SHjtRow>> hjtDefaultRightBlocks() {
  return {{
      {2000, 1, 100, false},
      {2001, 1, 101, false},
      {2002, 3, 300, false},
      {2003, 0, 400, true},
  }};
}

std::vector<std::string> hjtRunHashJoin(EJoinType joinType, EJoinSubType subType,
                                        const std::vector<std::vector<SHjtRow>>& leftBlocks,
                                        const std::vector<std::vector<SHjtRow>>& rightBlocks, int64_t limit,
                                        int32_t* pBlockNum, const char* taskId, int32_t forcedResultCapacity = 0,
                                        SNode* pFullOnCond = nullptr, int64_t estimatedLeftRows = -1,
                                        int64_t estimatedRightRows = -1, int32_t keySlot = HJT_KEY_SLOT,
                                        bool secondKey = false) {
  SExecTaskInfo* pTask = hjtCreateTaskInfo(taskId);
  if (pTask == nullptr) {
    nodesDestroyNode(pFullOnCond);
    return {};
  }

  SOperatorInfo* pLeft = hjtCreateSourceOperator(HJT_LEFT_BLK_ID, leftBlocks, pTask);
  SOperatorInfo* pRight = hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, rightBlocks, pTask);
  if (pLeft == nullptr || pRight == nullptr) {
    ADD_FAILURE() << "failed to create hash join source operator";
    if (pLeft != nullptr) {
      destroyOperator(pLeft);
    }
    if (pRight != nullptr) {
      destroyOperator(pRight);
    }
    taosMemoryFree(pTask);
    nodesDestroyNode(pFullOnCond);
    return {};
  }
  SOperatorInfo* downstream[] = {pLeft, pRight};
  SHashJoinPhysiNode* pJoinNode = hjtCreateHashJoinNode(joinType, subType, hjtCountRows(leftBlocks),
                                                       hjtCountRows(rightBlocks), limit, keySlot, secondKey);
  if (pJoinNode == nullptr) {
    destroyOperator(pLeft);
    destroyOperator(pRight);
    taosMemoryFree(pTask);
    ADD_FAILURE() << "failed to create hash join node";
    nodesDestroyNode(pFullOnCond);
    return {};
  }
  pJoinNode->pFullOnCond = pFullOnCond;
  if (estimatedLeftRows >= 0) {
    pJoinNode->inputStat[0].inputRowNum = estimatedLeftRows;
  }
  if (estimatedRightRows >= 0) {
    pJoinNode->inputStat[1].inputRowNum = estimatedRightRows;
  }

  SOperatorInfo* pJoin = nullptr;
  int32_t createCode = createHashJoinOperatorInfo(downstream, 2, pJoinNode, pTask, &pJoin);
  if (createCode != TSDB_CODE_SUCCESS || pJoin == nullptr) {
    ADD_FAILURE() << "createHashJoinOperatorInfo failed, code=" << createCode;
    nodesDestroyNode(reinterpret_cast<SNode*>(pJoinNode));
    taosMemoryFree(pTask);
    return {};
  }

  std::vector<std::string> actual;
  if (forcedResultCapacity > 0) {
    SHJoinOperatorInfo* pInfo = static_cast<SHJoinOperatorInfo*>(pJoin->info);
    pInfo->finBlk->info.capacity = forcedResultCapacity;
    if (pInfo->midBlk != nullptr) {
      pInfo->midBlk->info.capacity = forcedResultCapacity;
    }
    pInfo->blkThreshold = (std::max)(1, static_cast<int32_t>(forcedResultCapacity * HJOIN_BLK_THRESHOLD_RATIO));
  }
  actual = hjtDrain(pJoin, pBlockNum);
  destroyOperator(pJoin);

  nodesDestroyNode(reinterpret_cast<SNode*>(pJoinNode));
  taosMemoryFree(pTask);
  return actual;
}

void hjtExpectRows(const std::vector<std::string>& actual, std::vector<std::string> expected) {
  std::sort(expected.begin(), expected.end());
  EXPECT_EQ(actual, expected);
}
constexpr int32_t HJT_COUNT_SLOT = HJT_COL_NUM * 2;

void hjtEnableCountOnly(SHashJoinPhysiNode* pJoin) {
  SSlotDescNode* pSlot = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_SLOT_DESC, reinterpret_cast<SNode**>(&pSlot)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pSlot, nullptr);
  pSlot->slotId = HJT_COUNT_SLOT;
  pSlot->dataType.type = TSDB_DATA_TYPE_BIGINT;
  pSlot->dataType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
  EXPECT_EQ(nodesListMakeStrictAppend(&pJoin->node.pOutputDataBlockDesc->pSlots,
                                      reinterpret_cast<SNode*>(pSlot)),
            TSDB_CODE_SUCCESS);
  pJoin->node.pOutputDataBlockDesc->totalRowSize += pSlot->dataType.bytes;
  pJoin->node.pOutputDataBlockDesc->outputRowSize += pSlot->dataType.bytes;
  pJoin->countOnly = true;
  pJoin->countSlotId = HJT_COUNT_SLOT;
}

int64_t hjtRunHashJoinCount(EJoinType joinType, EJoinSubType subType,
                            const std::vector<std::vector<SHjtRow>>& leftBlocks,
                            const std::vector<std::vector<SHjtRow>>& rightBlocks, const char* taskId,
                            SNode* pFullOnCond = nullptr, int32_t keySlot = HJT_KEY_SLOT,
                            bool tsSet = false, bool secondKey = false) {
  SExecTaskInfo* pTask = hjtCreateTaskInfo(taskId);
  if (pTask == nullptr) {
    nodesDestroyNode(pFullOnCond);
    return -1;
  }

  SOperatorInfo* pLeft = hjtCreateSourceOperator(HJT_LEFT_BLK_ID, leftBlocks, pTask);
  SOperatorInfo* pRight = hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, rightBlocks, pTask);
  if (pLeft == nullptr || pRight == nullptr) {
    if (pLeft != nullptr) destroyOperator(pLeft);
    if (pRight != nullptr) destroyOperator(pRight);
    taosMemoryFree(pTask);
    nodesDestroyNode(pFullOnCond);
    return -1;
  }
  SOperatorInfo* downstream[] = {pLeft, pRight};
  SHashJoinPhysiNode* pJoinNode = hjtCreateHashJoinNode(joinType, subType, hjtCountRows(leftBlocks),
                                                       hjtCountRows(rightBlocks), 0, keySlot, secondKey);
  if (pJoinNode == nullptr) {
    destroyOperator(pLeft);
    destroyOperator(pRight);
    taosMemoryFree(pTask);
    nodesDestroyNode(pFullOnCond);
    return -1;
  }
  pJoinNode->pFullOnCond = pFullOnCond;
  pJoinNode->countOnlyTsSet = tsSet;
  hjtEnableCountOnly(pJoinNode);

  SOperatorInfo* pJoin = nullptr;
  int32_t createCode = createHashJoinOperatorInfo(downstream, 2, pJoinNode, pTask, &pJoin);
  EXPECT_EQ(createCode, TSDB_CODE_SUCCESS);
  EXPECT_NE(pJoin, nullptr);

  int64_t count = -1;
  if (pJoin != nullptr) {
    int32_t      blockNum = 0;
    SSDataBlock* pBlock = nullptr;
    while (hjtGetNext(pJoin, &pBlock) == TSDB_CODE_SUCCESS && pBlock != nullptr) {
      ++blockNum;
      EXPECT_EQ(pBlock->info.rows, 1);
      SColumnInfoData* pCol = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, HJT_COUNT_SLOT));
      EXPECT_NE(pCol, nullptr);
      if (pCol != nullptr) {
        count = *reinterpret_cast<int64_t*>(colDataGetData(pCol, 0));
      }
    }
    EXPECT_EQ(blockNum, 1);
    destroyOperator(pJoin);
  }

  nodesDestroyNode(reinterpret_cast<SNode*>(pJoinNode));
  taosMemoryFree(pTask);
  return count;
}

TEST(HashJoinCountOnly, matchesRowModeForEveryJoinType) {
  const struct {
    EJoinType    joinType;
    EJoinSubType subType;
  } cases[] = {
      {JOIN_TYPE_INNER, JOIN_STYPE_NONE},
      {JOIN_TYPE_LEFT, JOIN_STYPE_OUTER},
      {JOIN_TYPE_RIGHT, JOIN_STYPE_OUTER},
      {JOIN_TYPE_FULL, JOIN_STYPE_OUTER},
      {JOIN_TYPE_LEFT, JOIN_STYPE_SEMI},
      {JOIN_TYPE_LEFT, JOIN_STYPE_ANTI},
      {JOIN_TYPE_RIGHT, JOIN_STYPE_SEMI},
      {JOIN_TYPE_RIGHT, JOIN_STYPE_ANTI},
  };

  auto left = hjtDefaultLeftBlocks();
  auto right = hjtDefaultRightBlocks();

  for (const auto& c : cases) {
    for (int32_t fullCond = 0; fullCond < 2; ++fullCond) {
      int32_t blocks = 0;
      std::vector<std::string> rows =
          hjtRunHashJoin(c.joinType, c.subType, left, right, 0, &blocks, "hashCountRow", 0,
                         fullCond ? hjtCreateRightValueEqualsCond(100) : nullptr);
      int64_t count = hjtRunHashJoinCount(c.joinType, c.subType, left, right, "hashCountOnly",
                                          fullCond ? hjtCreateRightValueEqualsCond(100) : nullptr);
      EXPECT_EQ(count, static_cast<int64_t>(rows.size()))
          << "join=" << c.joinType << " sub=" << c.subType << " fullCond=" << fullCond;
    }
  }
}

TEST(HashJoinCountOnly, primaryTsSetMatchesRowMode) {
  const struct {
    EJoinType    joinType;
    EJoinSubType subType;
  } cases[] = {
      {JOIN_TYPE_INNER, JOIN_STYPE_NONE},
      {JOIN_TYPE_LEFT, JOIN_STYPE_OUTER},
      {JOIN_TYPE_FULL, JOIN_STYPE_OUTER},
      {JOIN_TYPE_LEFT, JOIN_STYPE_SEMI},
      {JOIN_TYPE_LEFT, JOIN_STYPE_ANTI},
  };

  // Same sub-table semantics: each side carries unique primary timestamps, and matching ts
  // values imply equal rows for every other join key.
  std::vector<std::vector<SHjtRow>> left = {{
      {1000, 1, 10, false},
      {1001, 1, 11, false},
      {1002, 2, 20, false},
      {1003, 3, 30, false},
  }};
  std::vector<std::vector<SHjtRow>> overlapping = {{
      {1000, 9, 90, false},
      {1003, 9, 93, false},
      {2000, 9, 200, false},
  }};
  std::vector<std::vector<SHjtRow>> disjoint = {{
      {5000, 5, 50, false},
  }};

  for (const auto& c : cases) {
    for (int32_t variant = 0; variant < 2; ++variant) {
      const auto& right = variant == 0 ? overlapping : disjoint;
      int32_t blocks = 0;
      std::vector<std::string> rows =
          hjtRunHashJoin(c.joinType, c.subType, left, right, 0, &blocks, "tsSetRow", 0, nullptr, -1, -1,
                         HJT_TS_SLOT);
      int64_t count =
          hjtRunHashJoinCount(c.joinType, c.subType, left, right, "tsSetCount", nullptr, HJT_TS_SLOT, true);
      EXPECT_EQ(count, static_cast<int64_t>(rows.size()))
          << "join=" << c.joinType << " sub=" << c.subType << " variant=" << variant;
    }
  }
}

TEST(HashJoinCountOnly, primaryTsSetTreatsNullSecondKeyAsUnmatched) {
  const struct {
    EJoinType    joinType;
    EJoinSubType subType;
  } cases[] = {
      {JOIN_TYPE_INNER, JOIN_STYPE_NONE},
      {JOIN_TYPE_LEFT, JOIN_STYPE_OUTER},
      {JOIN_TYPE_FULL, JOIN_STYPE_OUTER},
      {JOIN_TYPE_LEFT, JOIN_STYPE_SEMI},
      {JOIN_TYPE_LEFT, JOIN_STYPE_ANTI},
  };

  // The key is (ts, id); rows with equal ts carry the same id, including NULL. A NULL id must
  // keep the row out of the set (build) and count as a probe miss, like the generic hash join.
  std::vector<std::vector<SHjtRow>> left = {{
      {1000, 1, 10, false},
      {1001, 7, 11, true},
      {1002, 2, 20, false},
  }};
  std::vector<std::vector<SHjtRow>> right = {{
      {1000, 1, 90, false},
      {1001, 7, 91, true},
      {2000, 9, 200, false},
  }};

  for (const auto& c : cases) {
    int32_t blocks = 0;
    std::vector<std::string> rows =
        hjtRunHashJoin(c.joinType, c.subType, left, right, 0, &blocks, "tsSetNullRow", 0, nullptr, -1, -1,
                       HJT_TS_SLOT, true);
    int64_t count = hjtRunHashJoinCount(c.joinType, c.subType, left, right, "tsSetNullCount", nullptr,
                                        HJT_TS_SLOT, true, true);
    EXPECT_EQ(count, static_cast<int64_t>(rows.size()))
        << "join=" << c.joinType << " sub=" << c.subType;
  }
}

void hjtExpectHashJoinJumpCode(SOperatorInfo* pJoin, SExecTaskInfo* pTask,
                               int32_t expectedCode) {
  ASSERT_NE(expectedCode, 0);
  volatile bool called = false;
  if (setjmp(pTask->env) == expectedCode) {
    EXPECT_EQ(pTask->code, expectedCode);
    return;
  }
  ASSERT_FALSE(called) << "unexpected longjmp code, expected " << expectedCode;
  called = true;
  SSDataBlock* block = nullptr;
  const int32_t code = pJoin->fpSet.getNextFn(pJoin, &block);
  FAIL() << "expected longjmp, getNextFn returned " << code;
}

// Failure injection is scoped to constructor calls after all test inputs exist.
class ThetaConstructorFailureTest : public testing::Test {
 protected:
  static ThetaConstructorFailureTest* active;
  Stub stub;
  int allocation = 0;
  int failAt = 0;
  int destroyed = 0;

  static void* failCalloc(int64_t num, int64_t size) {
    if (++active->allocation == active->failAt) {
      terrno = TSDB_CODE_OUT_OF_MEMORY;
      return nullptr;
    }
    active->stub.reset(taosMemCalloc);
    void* result = taosMemCalloc(num, size);
    active->stub.set(taosMemCalloc, failCalloc);
    return result;
  }

  static int32_t failClone(const SNodeList*, SNodeList**) {
    return TSDB_CODE_OUT_OF_MEMORY;
  }

  static void countDestroy(void* info) {
    ++active->destroyed;
    hjtDestroySource(info);
  }

  void TearDown() override { active = nullptr; }
};

ThetaConstructorFailureTest* ThetaConstructorFailureTest::active = nullptr;

TEST_F(ThetaConstructorFailureTest, releasesBothSourcesOnEarlyAndLaterFailure) {
  active = this;
  // 1 and 2 fail the initial calloc calls; 3 fails nodesCloneList.
  for (int failure : {1, 2, 3}) {
    SExecTaskInfo* task = hjtCreateTaskInfo("thetaConstructorFailure");
    ASSERT_NE(task, nullptr);
    SOperatorInfo* sources[] = {
        hjtCreateSourceOperator(HJT_LEFT_BLK_ID, hjtDefaultLeftBlocks(), task),
        hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, hjtDefaultRightBlocks(), task),
    };
    ASSERT_NE(sources[0], nullptr);
    ASSERT_NE(sources[1], nullptr);
    sources[0]->fpSet.closeFn = countDestroy;
    sources[1]->fpSet.closeFn = countDestroy;
    SThetaJoinPhysiNode* node = hjtCreateThetaJoinNode(JOIN_TYPE_INNER, JOIN_STYPE_NONE);
    ASSERT_NE(node, nullptr);
    allocation = destroyed = 0;
    failAt = failure;
    if (failure < 3) {
      stub.set(taosMemCalloc, failCalloc);
    } else {
      stub.set(nodesCloneList, failClone);
    }
    SOperatorInfo* join = nullptr;
    int32_t code = createThetaJoinOperatorInfo(sources, 2, node, task, &join);
    stub.reset(taosMemCalloc);
    stub.reset(nodesCloneList);
    EXPECT_EQ(code, TSDB_CODE_OUT_OF_MEMORY);
    EXPECT_EQ(task->code, code);
    EXPECT_EQ(join, nullptr);
    EXPECT_EQ(destroyed, 2);
    nodesDestroyNode(reinterpret_cast<SNode*>(node));
    taosMemoryFree(task);
  }
}

TEST(HashJoinExecutor, semiTimeRangeKeepsRowsAfterExcludedPrefix) {
  for (EJoinType type : {JOIN_TYPE_LEFT, JOIN_TYPE_RIGHT}) {
    SExecTaskInfo* task = hjtCreateTaskInfo("semiTimeRange");
    ASSERT_NE(task, nullptr);
    SOperatorInfo* sources[] = {
        hjtCreateSourceOperator(HJT_LEFT_BLK_ID, {{{1000, 1, 10, false}, {1001, 2, 20, false}}}, task),
        hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, {{{1000, 1, 100, false}, {1001, 2, 200, false}}}, task),
    };
    SHashJoinPhysiNode* node = hjtCreateHashJoinNode(type, JOIN_STYPE_SEMI, 2, 2, 0);
    ASSERT_NE(node, nullptr);
    node->timeRange.skey = 1001;
    node->timeRange.ekey = 1001;
    node->timeRangeTarget = HASH_JOIN_TIME_RANGE_LEFT |
                            HASH_JOIN_TIME_RANGE_RIGHT;
    SOperatorInfo* join = nullptr;
    ASSERT_EQ(createHashJoinOperatorInfo(sources, 2, node, task, &join), TSDB_CODE_SUCCESS);
    int32_t blocks = 0;
    hjtExpectRows(hjtDrain(join, &blocks), {"1001|2|20|1001|2|200"});
    destroyOperator(join);
    nodesDestroyNode(reinterpret_cast<SNode*>(node));
    taosMemoryFree(task);
  }
}

TEST(HashJoinExecutor, fullOuterPreservesMixedPrecisionUnmatchedKeys) {
  for (bool nullKey : {false, true}) {
    SExecTaskInfo* task = hjtCreateTaskInfo("fullOuterMixedPrecision");
    ASSERT_NE(task, nullptr);
    SOperatorInfo* sources[] = {
        hjtCreateSourceOperator(HJT_LEFT_BLK_ID, {{{1000000, 1, 10, false}}}, task),
        hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, {{{2000, 2, 20, nullKey}}}, task),
    };
    SHashJoinPhysiNode* node = hjtCreateHashJoinNode(JOIN_TYPE_FULL, JOIN_STYPE_OUTER, 10, 1, 0);
    ASSERT_NE(node, nullptr);
    hjtAppendKey(&node->pOnLeft, HJT_LEFT_BLK_ID, HJT_TS_SLOT);
    hjtAppendKey(&node->pOnRight, HJT_RIGHT_BLK_ID, HJT_TS_SLOT);
    reinterpret_cast<SColumnNode*>(nodesListGetNode(node->pOnLeft, 1))->node.resType.precision =
        TSDB_TIME_PRECISION_MICRO;
    auto* leftInfo = static_cast<SHjtSourceInfo*>(sources[0]->info);
    static_cast<SColumnInfoData*>(taosArrayGet(leftInfo->blocks[0]->pDataBlock, HJT_TS_SLOT))->info.precision =
        TSDB_TIME_PRECISION_MICRO;
    reinterpret_cast<SSlotDescNode*>(nodesListGetNode(node->node.pOutputDataBlockDesc->pSlots, 0))->dataType.precision =
        TSDB_TIME_PRECISION_MICRO;
    SOperatorInfo* join = nullptr;
    ASSERT_EQ(createHashJoinOperatorInfo(sources, 2, node, task, &join), TSDB_CODE_SUCCESS);
    int32_t blocks = 0;
    hjtExpectRows(hjtDrain(join, &blocks), {
        "1000000|1|10|NULL|NULL|NULL",
        nullKey ? "NULL|NULL|NULL|2000|NULL|20" : "NULL|NULL|NULL|2000|2|20",
    });
    destroyOperator(join);
    nodesDestroyNode(reinterpret_cast<SNode*>(node));
    taosMemoryFree(task);
  }
}

TEST(HashJoinExecutor, constantPrimaryTimestampUsesOutputPrecision) {
  for (const auto& test : {std::pair<int8_t, int8_t>{TSDB_TIME_PRECISION_MILLI, TSDB_TIME_PRECISION_MICRO},
                           {TSDB_TIME_PRECISION_MICRO, TSDB_TIME_PRECISION_MILLI}}) {
    SSDataBlock* rawBlock = nullptr;
    ASSERT_EQ(createDataBlock(&rawBlock), TSDB_CODE_SUCCESS);
    std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> block(rawBlock, blockDataDestroy);
    SColumnInfoData col = createColumnInfoData(TSDB_DATA_TYPE_TIMESTAMP, sizeof(int64_t), 0);
    col.info.precision = test.second;
    ASSERT_EQ(blockDataAppendColInfo(rawBlock, &col), TSDB_CODE_SUCCESS);
    ASSERT_EQ(blockDataEnsureCapacity(rawBlock, 2), TSDB_CODE_SUCCESS);

    SHJoinTableCtx table = {};
    SNode expression = {};
    table.primExpr = &expression;
    table.primCtx.type = HJ_PRIM_VALUE;
    table.primCtx.targetSlotId = 0;
    table.primCtx.precision = test.first;
    table.primCtx.constTs = test.first == TSDB_TIME_PRECISION_MILLI ? 1234 : 1234000;
    ASSERT_EQ(hJoinLaunchPrimExpr(rawBlock, &table, 0, 1), TSDB_CODE_SUCCESS);
    auto* output = static_cast<SColumnInfoData*>(taosArrayGet(rawBlock->pDataBlock, 0));
    int64_t expected = test.second == TSDB_TIME_PRECISION_MILLI ? 1234 : 1234000;
    for (int32_t row = 0; row < 2; ++row) {
      ASSERT_FALSE(colDataIsNull_s(output, row));
      EXPECT_EQ(*reinterpret_cast<int64_t*>(colDataGetData(output, row)), expected);
    }
  }
}

// Observe detached row ownership without relying on allocator reuse or a crash.
class HashJoinDetachedRowsTest : public testing::Test {
 protected:
  static HashJoinDetachedRowsTest* active;
  Stub stub;
  SBufRowInfo* rows[2] = {};
  int frees[2] = {};

  static void recordFree(void* ptr) {
    for (int i = 0; i < 2; ++i) {
      if (ptr == active->rows[i]) {
        ++active->frees[i];
        return;
      }
    }
    active->stub.reset(taosMemFree);
    taosMemFree(ptr);
    active->stub.set(taosMemFree, recordFree);
  }

  void TearDown() override {
    stub.reset(taosMemFree);
    for (auto* row : rows) taosMemoryFree(row);
    active = nullptr;
  }
};

HashJoinDetachedRowsTest* HashJoinDetachedRowsTest::active = nullptr;

TEST_F(HashJoinDetachedRowsTest, freesDetachedBatchWhenStoredPageIsMissing) {
  active = this;
  SHJoinOperatorInfo join = {};
  SHJoinTableCtx build = {};
  SHJoinTableCtx probe = {};
  SSDataBlock result = {};
  join.joinType = JOIN_TYPE_FULL;
  join.pBuild = &build;
  join.pProbe = &probe;
  join.finBlk = &result;
  join.blkThreshold = 8;
  join.ctx.limit = INT64_MAX;
  result.info.capacity = 8;
  join.pRowBufs = taosArrayInit(1, sizeof(SBufPageInfo));
  ASSERT_NE(join.pRowBufs, nullptr);
  for (auto& row : rows) {
    row = static_cast<SBufRowInfo*>(taosMemoryCalloc(1, sizeof(SBufRowInfo)));
    ASSERT_NE(row, nullptr);
  }
  rows[0]->next = rows[1];
  join.ctx.pBuildNullRows = rows[0];
  stub.set(taosMemFree, recordFree);
  EXPECT_EQ(hJoinEmitBuildNMatchRows(&join), TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
  stub.reset(taosMemFree);
  EXPECT_EQ(frees[0], 1);
  EXPECT_EQ(frees[1], 1);
  EXPECT_EQ(join.ctx.pBuildNullRows, nullptr);
  taosArrayDestroy(join.pRowBufs);
}

class HashJoinMatchRangeTest : public HashJoinDetachedRowsTest {
 protected:
  void createJoin(const std::vector<std::vector<SHjtRow>>& probe,
                  const std::vector<std::vector<SHjtRow>>& build,
                  int64_t limit = 0, SNode* filter = nullptr,
                  int32_t varcharKeyBytes = 0) {
    ASSERT_NO_FATAL_FAILURE(createPlan(limit, filter, varcharKeyBytes));
    SOperatorInfo* sources[] = {
        hjtCreateSourceOperator(HJT_LEFT_BLK_ID, probe, task, varcharKeyBytes),
        hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, build, task, varcharKeyBytes),
    };
    ASSERT_NO_FATAL_FAILURE(openJoin(sources));
  }

  void createPlan(int64_t limit, SNode* filter, int32_t varcharKeyBytes = 0) {
    plan = hjtCreateHashJoinNode(JOIN_TYPE_FULL, JOIN_STYPE_OUTER, 10, 1,
                                 limit);
    ASSERT_NE(plan, nullptr);
    plan->node.pConditions = filter;
    plan->timeRange = {1000, 1000};
    plan->timeRangeTarget = HASH_JOIN_TIME_RANGE_MATCH_ONLY;
    if (varcharKeyBytes > 0) {
      ASSERT_NO_FATAL_FAILURE(setVarcharKey(plan->pOnLeft, HJT_LEFT_BLK_ID,
                                           HJT_KEY_SLOT, varcharKeyBytes));
      ASSERT_NO_FATAL_FAILURE(setVarcharKey(plan->pOnRight, HJT_RIGHT_BLK_ID,
                                           HJT_COL_NUM + HJT_KEY_SLOT,
                                           varcharKeyBytes));
    } else {
      hjtAppendKey(&plan->pOnLeft, HJT_LEFT_BLK_ID, HJT_TS_SLOT);
      hjtAppendKey(&plan->pOnRight, HJT_RIGHT_BLK_ID, HJT_TS_SLOT);
    }

    task = hjtCreateTaskInfo("fullHashJoinMatchRange");
    ASSERT_NE(task, nullptr);
  }

  void openJoin(SOperatorInfo** sources) {
    ASSERT_NE(sources[0], nullptr);
    ASSERT_NE(sources[1], nullptr);
    ASSERT_EQ(createHashJoinOperatorInfo(sources, 2, plan, task, &join),
              TSDB_CODE_SUCCESS);
    info = static_cast<SHJoinOperatorInfo*>(join->info);
    info->finBlk->info.capacity = 3;
    info->blkThreshold = 2;
  }

  void setVarcharKey(SNodeList* keys, int32_t blockId, int32_t resultSlot,
                     int32_t bytes) {
    auto* key = reinterpret_cast<SColumnNode*>(nodesListGetNode(keys, 0));
    key->node.resType.type = TSDB_DATA_TYPE_VARCHAR;
    key->node.resType.bytes = bytes;
    setProjection(resultSlot, HJT_KEY_SLOT, TSDB_DATA_TYPE_VARCHAR, bytes);
    auto* ts = reinterpret_cast<SNode*>(hjtCreateColumn(blockId, HJT_TS_SLOT));
    ASSERT_EQ(nodesListPushFront(keys, ts), TSDB_CODE_SUCCESS);
  }

  void setProjection(int32_t resultSlot, int32_t sourceSlot, int8_t type,
                     int32_t bytes) {
    auto* target = reinterpret_cast<STargetNode*>(
        nodesListGetNode(plan->pTargets, resultSlot));
    auto* column = reinterpret_cast<SColumnNode*>(target->pExpr);
    column->slotId = sourceSlot;
    column->node.resType.type = type;
    column->node.resType.bytes = bytes;
    auto* desc = plan->node.pOutputDataBlockDesc;
    auto* slot = reinterpret_cast<SSlotDescNode*>(
        nodesListGetNode(desc->pSlots, resultSlot));
    desc->totalRowSize = desc->totalRowSize - slot->dataType.bytes + bytes;
    desc->outputRowSize = desc->outputRowSize - slot->dataType.bytes + bytes;
    slot->dataType = column->node.resType;
  }

  void checkWideBuildKeys(bool projectKey, bool distinct) {
    constexpr int32_t keyBytes = HJT_WIDE_KEY_BYTES;
    constexpr int32_t keyLen = keyBytes - VARSTR_HEADER_SIZE;
    const int32_t blockRows = distinct ? 64 : 1024;
    const int32_t rowCount = 2 * blockRows;
    constexpr int32_t buildKeySlot = HJT_COL_NUM + HJT_KEY_SLOT;
    constexpr int32_t buildIdSlot = HJT_COL_NUM + HJT_VAL_SLOT;
    ASSERT_NO_FATAL_FAILURE(createPlan(0, nullptr, keyBytes));
    if (!projectKey) {
      setProjection(buildKeySlot, HJT_VAL_SLOT, TSDB_DATA_TYPE_INT,
                    sizeof(int32_t));
    }

    std::vector<std::vector<SHjtRow>> build(2);
    for (int32_t id = 0; id < rowCount; ++id) {
      build[id / blockRows].push_back({1001, distinct ? id : 'x', id, false});
    }
    SOperatorInfo* sources[] = {
        hjtCreateSourceOperator(HJT_LEFT_BLK_ID, {}, task, keyBytes),
        hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, build, task, keyBytes),
    };
    ASSERT_NO_FATAL_FAILURE(openJoin(sources));

    size_t tableBytes = 0;
    std::vector<bool> seen(rowCount);
    int32_t rows = 0;
    while (true) {
      SSDataBlock* result = nullptr;
      ASSERT_EQ(hjtGetNext(join, &result), TSDB_CODE_SUCCESS);
      if (result == nullptr) {
        break;
      }
      if (rows == 0) {
        const int32_t expectedKeys = projectKey ? (distinct ? rowCount : 1) : 0;
        EXPECT_EQ(tSimpleHashGetSize(info->pUnmatchedVarKeys), expectedKeys);
        if (projectKey && distinct) {
          void* entry = nullptr;
          int32_t bucket = 0;
          int32_t previous = -1;
          int32_t occupied = 0;
          while ((entry = tSimpleHashIterate(info->pUnmatchedVarKeys, entry,
                                             &bucket)) != nullptr) {
            if (bucket != previous) ++occupied;
            previous = bucket;
          }
          EXPECT_GE(occupied, expectedKeys / 4);
        }
        tableBytes = tSimpleHashGetMemSize(info->pKeyHash) +
                     tSimpleHashGetMemSize(info->pUnmatchedVarKeys);
      }
      auto* idCol = static_cast<SColumnInfoData*>(
          taosArrayGet(result->pDataBlock, buildIdSlot));
      for (int32_t i = 0; i < result->info.rows; ++i) {
        ASSERT_FALSE(colDataIsNull_s(idCol, i));
        int32_t id = 0;
        memcpy(&id, colDataGetData(idCol, i), sizeof(id));
        ASSERT_GE(id, 0);
        ASSERT_LT(id, rowCount);
        ASSERT_FALSE(seen[id]);
        seen[id] = true;
        ++rows;
        EXPECT_EQ(hjtCellToString(result, HJT_TS_SLOT, i), "NULL");
        EXPECT_EQ(hjtCellToString(result, buildKeySlot, i),
                  projectKey ? std::string(keyLen, distinct ? id : 'x')
                             : std::to_string(id));
      }
    }
    EXPECT_EQ(rows, rowCount);

    // Rows fit in one page. Only projected distinct keys own string payloads.
    const uint64_t keyCount = projectKey ? (distinct ? rowCount : 1) : 0;
    const uint64_t peakBudget = HASH_JOIN_DEFAULT_PAGE_SIZE + tableBytes +
                                rowCount * sizeof(SBufRowInfo) +
                                keyCount * keyBytes;
    EXPECT_LE(info->execInfo.hashMemPeakBytes, peakBudget);
    if (!projectKey) {
      ASSERT_EQ(taosArrayGetSize(info->pRowBufs), 1u);
      auto* page = static_cast<SBufPageInfo*>(taosArrayGet(info->pRowBufs, 0));
      // Each row uses two bitmaps, its timestamp and two ID output slots.
      const int32_t rowBytes = BitmapLen(info->pBuild->keyNum) +
                               info->pBuild->valBitMapSize + sizeof(int64_t) +
                               2 * sizeof(int32_t);
      EXPECT_LE(page->offset, rowCount * rowBytes);
    }
  }

  void TearDown() override {
    if (join != nullptr) {
      destroyOperator(join);
    }
    nodesDestroyNode(reinterpret_cast<SNode*>(plan));
    taosMemoryFree(task);
    HashJoinDetachedRowsTest::TearDown();
  }

  SHashJoinPhysiNode* plan = nullptr;
  SExecTaskInfo* task = nullptr;
  SOperatorInfo* join = nullptr;
  SHJoinOperatorInfo* info = nullptr;
};

TEST_F(HashJoinMatchRangeTest, compactIndexPreservesProbeKeysAcrossBlocks) {
  constexpr int32_t bytes = 1024;
  ASSERT_NO_FATAL_FAILURE(createPlan(0, nullptr, bytes));
  plan->joinType = JOIN_TYPE_LEFT;
  plan->timeRange = {INT64_MIN, INT64_MAX};
  plan->timeRangeTarget = 0;
  task->execModel = OPTR_EXEC_MODEL_BATCH;
  std::vector<SHjtRow> build;
  for (int id = 0; id < 7; ++id) {
    build.push_back({1000, 'x', id, false});
  }
  const std::vector<SHjtRow> probe = {{1000, 'x', 1, false},
                                     {1000, 'y', 2, false}};
  SOperatorInfo* sources[] = {
      hjtCreateSourceOperator(HJT_LEFT_BLK_ID, {probe}, task, bytes),
      hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, {build}, task, bytes),
  };
  ASSERT_NO_FATAL_FAILURE(openJoin(sources));
  const std::string x(bytes - VARSTR_HEADER_SIZE, 'x');
  const std::string y(bytes - VARSTR_HEADER_SIZE, 'y');
  std::vector<std::string> expected;
  for (int id = 0; id < 7; ++id) {
    expected.push_back("1000|" + x + "|1|1000|" + x + "|" +
                       std::to_string(id));
  }
  expected.push_back("1000|" + y + "|2|NULL|NULL|NULL");
  SSDataBlock* first = nullptr;
  ASSERT_EQ(hjtGetNext(join, &first), TSDB_CODE_SUCCESS);
  ASSERT_NE(first, nullptr);
  ASSERT_EQ(tSimpleHashGetSize(info->pKeyHash), 1);
  int32_t slot = 0;
  void* group = tSimpleHashIterate(info->pKeyHash, nullptr, &slot);
  ASSERT_NE(group, nullptr);
  size_t len = 0;
  ASSERT_NE(tSimpleHashGetKey(group, &len), nullptr);
  EXPECT_EQ(len, 16u);
  std::vector<std::string> actual;
  for (int32_t i = 0; i < first->info.rows; ++i) {
    actual.push_back(hjtRowToString(first, i));
  }
  int32_t blocks = 0;
  auto rest = hjtDrain(join, &blocks);
  EXPECT_GT(blocks, 0);
  actual.insert(actual.end(), rest.begin(), rest.end());
  std::sort(actual.begin(), actual.end());
  hjtExpectRows(actual, expected);
}

class HashJoinPrefixTest
    : public HashJoinMatchRangeTest,
      public testing::WithParamInterface<std::pair<EJoinType, EJoinSubType>> {};

TEST_P(HashJoinPrefixTest, resumesExcludedPrefixAtCapacity) {
  ASSERT_NO_FATAL_FAILURE(createPlan(0, nullptr));
  plan->joinType = GetParam().first;
  plan->subType = GetParam().second;
  if (plan->joinType == JOIN_TYPE_LEFT) {
    plan->timeRangeTarget = HASH_JOIN_TIME_RANGE_LEFT;
  }

  std::vector<SHjtRow> probe;
  std::vector<std::string> expected;
  for (int32_t id = 1; id <= 6; ++id) {
    probe.push_back({990, 1, id, false});
    expected.push_back("990|1|" + std::to_string(id) + "|NULL|NULL|NULL");
  }
  probe.push_back({1000, 2, 7, false});
  probe.push_back({1000, 3, 8, false});
  expected.push_back("1000|2|7|NULL|NULL|NULL");
  if (plan->subType != JOIN_STYPE_ANTI) {
    expected.push_back("1000|3|8|1000|3|9");
  }
  SOperatorInfo* sources[] = {
      hjtCreateSourceOperator(HJT_LEFT_BLK_ID, {probe}, task),
      hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, {{{1000, 3, 9, false}}}, task),
  };
  ASSERT_NO_FATAL_FAILURE(openJoin(sources));
  int32_t blocks = 0;
  hjtExpectRows(hjtDrain(join, &blocks), expected);
}

INSTANTIATE_TEST_SUITE_P(
    PreservedRows, HashJoinPrefixTest,
    testing::Values(std::make_pair(JOIN_TYPE_LEFT, JOIN_STYPE_OUTER),
                    std::make_pair(JOIN_TYPE_FULL, JOIN_STYPE_OUTER),
                    std::make_pair(JOIN_TYPE_LEFT, JOIN_STYPE_ANTI)));

TEST_F(HashJoinMatchRangeTest, resumesOutOfRangeProbeRowsWithLimit) {
  ASSERT_NO_FATAL_FAILURE(createJoin(
      {{{1001, 1, 11, false}, {1002, 1, 12, false}, {1003, 1, 13, false},
        {1004, 1, 14, false}, {1005, 1, 15, false}},
       {{1006, 1, 16, false}, {1007, 1, 17, false}, {1008, 1, 18, false}}},
      {{{1001, 1, 21, false}}}, 7));

  int32_t blocks = 0;
  hjtExpectRows(hjtDrain(join, &blocks), {
      "1001|1|11|NULL|NULL|NULL", "1002|1|12|NULL|NULL|NULL",
      "1003|1|13|NULL|NULL|NULL", "1004|1|14|NULL|NULL|NULL",
      "1005|1|15|NULL|NULL|NULL", "1006|1|16|NULL|NULL|NULL",
      "1007|1|17|NULL|NULL|NULL",
  });
  EXPECT_EQ(blocks, 3);
}

TEST_F(HashJoinMatchRangeTest, preservesOutOfRangeVarcharKeys) {
  constexpr int32_t keyBytes = VARSTR_HEADER_SIZE + 3;
  ASSERT_NO_FATAL_FAILURE(createJoin(
      {{{1001, 'x', 11, false}, {1002, 'x', 12, false},
        {1003, 'y', 13, false}}},
      {{{1001, 'z', 21, false}, {1002, 'w', 22, false}}},
      0, nullptr, keyBytes));

  SSDataBlock* result = nullptr;
  ASSERT_EQ(hjtGetNext(join, &result), TSDB_CODE_SUCCESS);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->info.rows, 3);
  EXPECT_EQ(hjtRowToString(result, 0), "1001|xxx|11|NULL|NULL|NULL");
  EXPECT_EQ(hjtRowToString(result, 1), "1002|xxx|12|NULL|NULL|NULL");
  EXPECT_EQ(hjtRowToString(result, 2), "1003|yyy|13|NULL|NULL|NULL");

  ASSERT_EQ(hjtGetNext(join, &result), TSDB_CODE_SUCCESS);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->info.rows, 2);
  EXPECT_EQ(hjtRowToString(result, 0), "NULL|NULL|NULL|1002|www|22");
  EXPECT_EQ(hjtRowToString(result, 1), "NULL|NULL|NULL|1001|zzz|21");
}

TEST_F(HashJoinMatchRangeTest, sharesRepeatedExcludedWideBuildKeys) {
  checkWideBuildKeys(true, false);
}

TEST_F(HashJoinMatchRangeTest, skipsUnprojectedExcludedWideBuildKeys) {
  checkWideBuildKeys(false, false);
}

TEST_F(HashJoinMatchRangeTest, retainsDistinctExcludedWideBuildKeys) {
  checkWideBuildKeys(true, true);
}

TEST_F(HashJoinMatchRangeTest, sharesRepeatedWideProbeKeyInCompleteBatch) {
  constexpr int32_t blockRows = 1024;
  std::vector<SHjtRow> probe(blockRows, {1001, 'x', 11, false});
  ASSERT_NO_FATAL_FAILURE(createJoin({probe}, {}, 0, nullptr,
                                     HJT_WIDE_KEY_BYTES));
  ASSERT_EQ(blockDataEnsureCapacity(info->finBlk, blockRows),
            TSDB_CODE_SUCCESS);
  info->blkThreshold = blockRows;

  SSDataBlock* result = nullptr;
  ASSERT_EQ(hjtGetNext(join, &result), TSDB_CODE_SUCCESS);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->info.rows, blockRows);
  auto* key = static_cast<SColumnInfoData*>(
      taosArrayGet(result->pDataBlock, HJT_KEY_SLOT));
  ASSERT_NE(key, nullptr);
  EXPECT_EQ(key->varmeta.length, HJT_WIDE_KEY_BYTES);
  const std::string expected(HJT_WIDE_KEY_BYTES - VARSTR_HEADER_SIZE, 'x');
  EXPECT_EQ(hjtCellToString(result, HJT_KEY_SLOT, 0), expected);
  EXPECT_EQ(hjtCellToString(result, HJT_KEY_SLOT, blockRows - 1), expected);
}

TEST_F(HashJoinMatchRangeTest, filtersOutOfRangeRowsInUnorderedBlockMiddle) {
  ASSERT_NO_FATAL_FAILURE(createPlan(0, nullptr));
  int64_t matchTs = 1000;
  plan->pFullOnCond = hjtCreateResultEqualsCond(HJT_TS_SLOT, &matchTs);
  SOperatorInfo* sources[] = {
      hjtCreateSourceOperator(HJT_LEFT_BLK_ID,
          {{{1000, 1, 11, false}, {1001, 2, 12, false},
            {1000, 3, 13, false}}}, task),
      hjtCreateSourceOperator(HJT_RIGHT_BLK_ID,
          {{{1000, 1, 21, false}, {1001, 2, 22, false},
            {1000, 3, 23, false}}}, task),
  };
  ASSERT_NO_FATAL_FAILURE(openJoin(sources));

  int32_t blocks = 0;
  hjtExpectRows(hjtDrain(join, &blocks), {
      "1000|1|11|1000|1|21", "1000|3|13|1000|3|23",
      "1001|2|12|NULL|NULL|NULL", "NULL|NULL|NULL|1001|2|22",
  });
}

TEST_F(HashJoinMatchRangeTest, preservesUnorderedVarOffsetsInExcludedProbe) {
  ASSERT_NO_FATAL_FAILURE(createJoin(
      {{{1001, 'a', 11, false}, {1002, 'b', 12, false},
        {1003, 'c', 13, false}},
       {{1004, 'a', 14, false}, {1005, 0, 15, true},
        {1006, 'b', 16, false}, {1007, 'c', 17, false}}},
      {}, 0, nullptr, HJT_VARCHAR_BYTES));

  info->finBlk->info.capacity = 4;
  auto* source = static_cast<SHjtSourceInfo*>(info->pProbe->downStream->info);
  for (auto* block : source->blocks) {
    auto* col = static_cast<SColumnInfoData*>(
        taosArrayGet(block->pDataBlock, HJT_KEY_SLOT));
    ASSERT_FALSE(col->reassigned);
    auto* offsets = col->varmeta.offset;
    const int32_t last = block->info.rows - 1;
    std::swap(offsets[last - 1], offsets[last]);
  }

  int32_t blocks = 0;
  hjtExpectRows(hjtDrain(join, &blocks), {
      "1001|a|11|NULL|NULL|NULL", "1002|c|12|NULL|NULL|NULL",
      "1003|b|13|NULL|NULL|NULL", "1004|a|14|NULL|NULL|NULL",
      "1005|NULL|15|NULL|NULL|NULL", "1006|c|16|NULL|NULL|NULL",
      "1007|b|17|NULL|NULL|NULL",
  });
  EXPECT_EQ(blocks, 2);
}

TEST_F(HashJoinMatchRangeTest, preservesVarValuesAcrossExcludedProbeBlocks) {
  ASSERT_NO_FATAL_FAILURE(createJoin(
      {{{1001, 'x', 11, false}, {1002, 'x', 12, false}},
       {{1003, 'y', 13, false}}},
      {}, 0, nullptr, HJT_VARCHAR_BYTES));
  info->blkThreshold = 3;

  SSDataBlock* result = nullptr;
  ASSERT_EQ(hjtGetNext(join, &result), TSDB_CODE_SUCCESS);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->info.rows, 3);

  std::vector<char> encoded(blockGetEncodeSize(result));
  const int32_t encodedLen = blockEncode(result, encoded.data(), encoded.size(),
                                         HJT_COL_NUM * 2);
  ASSERT_GT(encodedLen, 0);
  SSDataBlock* decoded = nullptr;
  ASSERT_EQ(createDataBlock(&decoded), TSDB_CODE_SUCCESS);
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> decodedBlock(
      decoded, blockDataDestroy);
  ASSERT_EQ(blockDecodeBounded(decoded, encoded.data(), encodedLen, nullptr),
            TSDB_CODE_SUCCESS);
  ASSERT_EQ(decoded->info.rows, 3);
  EXPECT_EQ(hjtCellToString(decoded, HJT_KEY_SLOT, 0), "x");
  EXPECT_EQ(hjtCellToString(decoded, HJT_KEY_SLOT, 1), "x");
  EXPECT_EQ(hjtCellToString(decoded, HJT_KEY_SLOT, 2), "y");

  SSDataBlock* copied = nullptr;
  ASSERT_EQ(createOneDataBlock(result, false, &copied), TSDB_CODE_SUCCESS);
  std::unique_ptr<SSDataBlock, decltype(&blockDataDestroy)> copiedBlock(
      copied, blockDataDestroy);
  ASSERT_EQ(blockDataEnsureCapacity(copied, 3), TSDB_CODE_SUCCESS);
  ASSERT_EQ(blockDataMergeNRows(copied, result, 0, 3), TSDB_CODE_SUCCESS);
  ASSERT_EQ(copied->info.rows, 3);
  EXPECT_EQ(hjtCellToString(copied, HJT_KEY_SLOT, 0), "x");
  EXPECT_EQ(hjtCellToString(copied, HJT_KEY_SLOT, 1), "x");
  EXPECT_EQ(hjtCellToString(copied, HJT_KEY_SLOT, 2), "y");
}

TEST_F(HashJoinMatchRangeTest, restoresUnalignedVarcharInExcludedBuild) {
  ASSERT_NO_FATAL_FAILURE(createPlan(0, nullptr));
  SOperatorInfo* sources[] = {
      hjtCreateSourceOperator(HJT_LEFT_BLK_ID, {}, task),
      hjtCreateSourceOperator(HJT_RIGHT_BLK_ID,
                              {{{1001, 7, 21, false}}}, task),
  };
  ASSERT_NE(sources[1], nullptr);
  auto* source = static_cast<SHjtSourceInfo*>(sources[1]->info);
  SSDataBlock* block = source->blocks.front();
  const int8_t tiny = -9;
  const VarDataLenT len = 1;
  char value[HJT_VARCHAR_BYTES];
  memcpy(value, &len, sizeof(len));
  value[VARSTR_HEADER_SIZE] = 'x';

  const SColumnInfoData columns[] = {
      createColumnInfoData(TSDB_DATA_TYPE_TINYINT, sizeof(tiny), HJT_COL_NUM),
      createColumnInfoData(TSDB_DATA_TYPE_VARCHAR, sizeof(value),
                           HJT_COL_NUM + 1),
  };
  const char* data[] = {reinterpret_cast<const char*>(&tiny), value};
  // The key, value bitmap and TINYINT put the VARCHAR at an odd offset.
  for (int32_t i = 0; i < 2; ++i) {
    SColumnInfoData col = columns[i];
    ASSERT_EQ(blockDataAppendColInfo(block, &col), TSDB_CODE_SUCCESS);
    auto* stored = static_cast<SColumnInfoData*>(
        taosArrayGet(block->pDataBlock, HJT_COL_NUM + i));
    ASSERT_EQ(colInfoDataEnsureCapacity(stored, 1, false), TSDB_CODE_SUCCESS);
    ASSERT_EQ(colDataSetVal(stored, 0, data[i], false), TSDB_CODE_SUCCESS);
    setProjection(HJT_COL_NUM + i, HJT_COL_NUM + i, col.info.type,
                  col.info.bytes);
  }
  ASSERT_NO_FATAL_FAILURE(openJoin(sources));

  SSDataBlock* result = nullptr;
  ASSERT_EQ(hjtGetNext(join, &result), TSDB_CODE_SUCCESS);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->info.rows, 1);
  auto* tinyCol = static_cast<SColumnInfoData*>(
      taosArrayGet(result->pDataBlock, HJT_COL_NUM));
  ASSERT_NE(tinyCol, nullptr);
  ASSERT_FALSE(colDataIsNull_s(tinyCol, 0));
  int8_t actualTiny = 0;
  memcpy(&actualTiny, colDataGetData(tinyCol, 0), sizeof(actualTiny));
  EXPECT_EQ(actualTiny, tiny);
  EXPECT_EQ(hjtCellToString(result, HJT_COL_NUM + 1, 0), "x");
  EXPECT_EQ(hjtCellToString(result, HJT_COL_NUM + HJT_VAL_SLOT, 0), "21");
}

TEST_F(HashJoinMatchRangeTest, rejectsReservedBuildRowPageId) {
  ASSERT_NO_FATAL_FAILURE(createJoin({}, {{{1001, 1, 21, false}}}));

  // Model the page count with empty entries instead of allocating row data.
  SArray* pages = info->pRowBufs;
  ASSERT_EQ(taosArrayGetSize(pages), 1u);
  ASSERT_NE(taosArrayReserve(pages, UINT16_MAX - 1), nullptr);

  hjtExpectHashJoinJumpCode(join, task, TSDB_CODE_QRY_NOT_ENOUGH_BUFFER);
  EXPECT_EQ(taosArrayGetSize(pages), UINT16_MAX);
  EXPECT_EQ(info->ctx.pBuildNullRows, nullptr);
}

TEST_F(HashJoinMatchRangeTest, skipsFullyFilteredUnmatchedBuildBlocks) {
  ASSERT_NO_FATAL_FAILURE(createJoin(
      {}, {{{1000, 1, 99, false}, {1001, 1, 21, false}, {1002, 1, 22, false},
            {1003, 1, 23, false}, {1004, 1, 24, false}}},
      0, hjtCreateRightValueEqualsCond(99)));

  int32_t blocks = 0;
  hjtExpectRows(hjtDrain(join, &blocks), {"NULL|NULL|NULL|1000|1|99"});
  EXPECT_EQ(blocks, 1);
}

TEST_F(HashJoinMatchRangeTest, freesPendingBuildRowsAfterCancellation) {
  ASSERT_NO_FATAL_FAILURE(createJoin(
      {}, {{{1001, 'x', 21, false}, {1002, 'x', 22, false},
            {1003, 'x', 23, false}, {1004, 0, 24, true}}},
      0, nullptr, HJT_VARCHAR_BYTES));

  SSDataBlock* result = nullptr;
  ASSERT_EQ(hjtGetNext(join, &result), TSDB_CODE_SUCCESS);
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->info.rows, 2);
  EXPECT_EQ(hjtRowToString(result, 0), "NULL|NULL|NULL|1004|NULL|24");
  EXPECT_EQ(hjtRowToString(result, 1), "NULL|NULL|NULL|1003|x|23");

  task->code = TSDB_CODE_TSC_QUERY_KILLED;
  hjtExpectHashJoinJumpCode(join, task, TSDB_CODE_TSC_QUERY_KILLED);
  auto* first = info->ctx.pBuildNullRows;
  ASSERT_NE(first, nullptr);
  auto* second = static_cast<SBufRowInfo*>(first->next);
  ASSERT_NE(second, nullptr);
  ASSERT_EQ(second->next, nullptr);

  active = this;
  rows[0] = first;
  rows[1] = second;
  stub.set(taosMemFree, recordFree);
  destroyOperator(join);
  join = nullptr;
  stub.reset(taosMemFree);
  EXPECT_EQ(frees[0], 1);
  EXPECT_EQ(frees[1], 1);
}

TEST(HashJoinExecutor, thetaHonorsCancellationBeforeAndAfterLoading) {
  for (bool loadFirst : {false, true}) {
    SExecTaskInfo* task = hjtCreateTaskInfo("thetaCancellation");
    ASSERT_NE(task, nullptr);
    SOperatorInfo* sources[] = {
        hjtCreateSourceOperator(HJT_LEFT_BLK_ID, hjtDefaultLeftBlocks(), task),
        hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, hjtDefaultRightBlocks(), task),
    };
    SThetaJoinPhysiNode* node = hjtCreateThetaJoinNode(JOIN_TYPE_INNER, JOIN_STYPE_NONE);
    ASSERT_NE(node, nullptr);
    SOperatorInfo* join = nullptr;
    ASSERT_EQ(createThetaJoinOperatorInfo(sources, 2, node, task, &join), TSDB_CODE_SUCCESS);
    SSDataBlock* result = nullptr;
    if (loadFirst) {
      EXPECT_EQ(join->fpSet.getNextFn(join, &result), TSDB_CODE_SUCCESS);
      EXPECT_NE(result, nullptr);
    }
    task->code = TSDB_CODE_TSC_QUERY_KILLED;
    EXPECT_EQ(join->fpSet.getNextFn(join, &result), TSDB_CODE_TSC_QUERY_KILLED);
    EXPECT_EQ(result, nullptr);
    if (!loadFirst) {
      EXPECT_EQ(static_cast<SHjtSourceInfo*>(sources[0]->info)->nextBlock, 0);
      EXPECT_EQ(static_cast<SHjtSourceInfo*>(sources[1]->info)->nextBlock, 0);
    }
    destroyOperator(join);
    nodesDestroyNode(reinterpret_cast<SNode*>(node));
    taosMemoryFree(task);
  }
}

TEST(HashJoinExecutor, thetaRejectsInvalidTargetBeforeExecution) {
  for (bool expressionTarget : {false, true}) {
    SExecTaskInfo* task = hjtCreateTaskInfo("thetaInvalidTarget");
    ASSERT_NE(task, nullptr);
    SOperatorInfo* sources[] = {
        hjtCreateSourceOperator(HJT_LEFT_BLK_ID, hjtDefaultLeftBlocks(), task),
        hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, hjtDefaultRightBlocks(), task),
    };
    SThetaJoinPhysiNode* node = hjtCreateThetaJoinNode(JOIN_TYPE_INNER, JOIN_STYPE_NONE);
    ASSERT_NE(node, nullptr);
    auto* target = reinterpret_cast<STargetNode*>(nodesListGetNode(node->pTargets, 0));
    if (expressionTarget) {
      nodesDestroyNode(target->pExpr);
      target->pExpr = nullptr;
      ASSERT_EQ(nodesMakeNode(QUERY_NODE_VALUE, &target->pExpr), TSDB_CODE_SUCCESS);
    } else {
      reinterpret_cast<SColumnNode*>(target->pExpr)->dataBlockId = 999;
    }
    SOperatorInfo* join = nullptr;
    EXPECT_EQ(createThetaJoinOperatorInfo(sources, 2, node, task, &join),
              TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    EXPECT_EQ(join, nullptr);
    nodesDestroyNode(reinterpret_cast<SNode*>(node));
    taosMemoryFree(task);
  }
}

TEST(HashJoinExecutor, leftOuterDuplicateAndUnmatchedProbeRows) {
  int32_t blockNum = 0;
  std::vector<std::string> actual =
      hjtRunHashJoin(JOIN_TYPE_LEFT, JOIN_STYPE_OUTER, hjtDefaultLeftBlocks(), hjtDefaultRightBlocks(), 0, &blockNum,
                     "HashJoinExecutor.leftOuterDuplicateAndUnmatchedProbeRows");
  hjtExpectRows(actual, {
                            "1000|1|10|2000|1|100",
                            "1000|1|10|2001|1|101",
                            "1001|1|11|2000|1|100",
                            "1001|1|11|2001|1|101",
                            "1002|2|20|NULL|NULL|NULL",
                            "1003|NULL|30|NULL|NULL|NULL",
                        });
  EXPECT_EQ(blockNum, 1);
}

TEST(HashJoinExecutor, rightOuterDuplicateAndUnmatchedProbeRows) {
  int32_t blockNum = 0;
  std::vector<std::string> actual =
      hjtRunHashJoin(JOIN_TYPE_RIGHT, JOIN_STYPE_OUTER, hjtDefaultLeftBlocks(), hjtDefaultRightBlocks(), 0, &blockNum,
                     "HashJoinExecutor.rightOuterDuplicateAndUnmatchedProbeRows");
  hjtExpectRows(actual, {
                            "1000|1|10|2000|1|100",
                            "1000|1|10|2001|1|101",
                            "1001|1|11|2000|1|100",
                            "1001|1|11|2001|1|101",
                            "NULL|NULL|NULL|2002|3|300",
                            "NULL|NULL|NULL|2003|NULL|400",
                        });
  EXPECT_EQ(blockNum, 1);
}

TEST(HashJoinExecutor, leftSemiKeepsMatchedProbeRowsOnce) {
  int32_t blockNum = 0;
  std::vector<std::string> actual =
      hjtRunHashJoin(JOIN_TYPE_LEFT, JOIN_STYPE_SEMI, hjtDefaultLeftBlocks(), hjtDefaultRightBlocks(), 0, &blockNum,
                     "HashJoinExecutor.leftSemiKeepsMatchedProbeRowsOnce");
  hjtExpectRows(actual, {
                            "1000|1|10|2001|1|101",
                            "1001|1|11|2001|1|101",
                        });
  EXPECT_EQ(blockNum, 1);
}

TEST(HashJoinExecutor, leftSemiResidualLimitIgnoresFailedBuildCandidate) {
  int32_t blockNum = 0;
  std::vector<std::string> actual =
      hjtRunHashJoin(JOIN_TYPE_LEFT, JOIN_STYPE_SEMI, hjtDefaultLeftBlocks(), hjtDefaultRightBlocks(), 1, &blockNum,
                     "HashJoinExecutor.leftSemiResidualLimitIgnoresFailedBuildCandidate", 0,
                     hjtCreateRightValueEqualsCond(100));
  hjtExpectRows(actual, {
                            "1000|1|10|2000|1|100",
                        });
  EXPECT_EQ(blockNum, 1);
}

TEST(HashJoinExecutor, fullOuterResidualKeepsMatchedBuildNodesUntilDestroy) {
  for (int32_t capacity : {1, 2, 16}) {
    int32_t blockNum = 0;
    std::vector<std::string> actual =
        hjtRunHashJoin(JOIN_TYPE_FULL, JOIN_STYPE_OUTER, hjtDefaultLeftBlocks(), hjtDefaultRightBlocks(), 0,
                       &blockNum, "HashJoinExecutor.fullOuterResidualKeepsMatchedBuildNodesUntilDestroy", capacity,
                       hjtCreateRightValueEqualsCond(100), 10, 4);
    hjtExpectRows(actual, {
                              "1000|1|10|2000|1|100",
                              "1001|1|11|2000|1|100",
                              "1002|2|20|NULL|NULL|NULL",
                              "1003|NULL|30|NULL|NULL|NULL",
                              "NULL|NULL|NULL|2001|1|101",
                              "NULL|NULL|NULL|2002|3|300",
                              "NULL|NULL|NULL|2003|NULL|400",
                          });
  }
}

TEST(HashJoinExecutor, rightSemiKeepsMatchedProbeRowsOnce) {
  int32_t blockNum = 0;
  std::vector<std::string> actual =
      hjtRunHashJoin(JOIN_TYPE_RIGHT, JOIN_STYPE_SEMI, hjtDefaultLeftBlocks(), hjtDefaultRightBlocks(), 0, &blockNum,
                     "HashJoinExecutor.rightSemiKeepsMatchedProbeRowsOnce");
  hjtExpectRows(actual, {
                            "1001|1|11|2000|1|100",
                            "1001|1|11|2001|1|101",
                        });
  EXPECT_EQ(blockNum, 1);
}

TEST(HashJoinExecutor, thetaSkipsEmptyInputBlocks) {
  SExecTaskInfo* pTask = hjtCreateTaskInfo("HashJoinExecutor.thetaSkipsEmptyInputBlocks");
  ASSERT_NE(pTask, nullptr);
  auto left = hjtDefaultLeftBlocks();
  auto right = hjtDefaultRightBlocks();
  left.insert(left.begin(), std::vector<SHjtRow>{});
  right.insert(right.begin(), std::vector<SHjtRow>{});
  right.push_back({});
  SOperatorInfo* downstream[] = {
      hjtCreateSourceOperator(HJT_LEFT_BLK_ID, left, pTask),
      hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, right, pTask),
  };
  if (downstream[0] == nullptr || downstream[1] == nullptr) {
    EXPECT_NE(downstream[0], nullptr);
    EXPECT_NE(downstream[1], nullptr);
    if (downstream[0] != nullptr) destroyOperator(downstream[0]);
    if (downstream[1] != nullptr) destroyOperator(downstream[1]);
    taosMemoryFree(pTask);
    return;
  }
  SThetaJoinPhysiNode* pNode = hjtCreateThetaJoinNode(JOIN_TYPE_INNER, JOIN_STYPE_NONE);
  if (pNode == nullptr) {
    destroyOperator(downstream[0]);
    destroyOperator(downstream[1]);
    taosMemoryFree(pTask);
    return;
  }
  pNode->pFullOnCond = hjtCreateRightValueEqualsCond(100);
  SOperatorInfo* pJoin = nullptr;
  if (createThetaJoinOperatorInfo(downstream, 2, pNode, pTask, &pJoin) != TSDB_CODE_SUCCESS) {
    ADD_FAILURE() << "failed to create theta join operator";
    nodesDestroyNode((SNode*)pNode);
    taosMemoryFree(pTask);
    return;
  }
  int32_t blockNum = 0;
  hjtExpectRows(hjtDrain(pJoin, &blockNum), {
      "1000|1|10|2000|1|100", "1001|1|11|2000|1|100",
      "1002|2|20|2000|1|100", "1003|NULL|30|2000|1|100",
  });
  destroyOperator(pJoin);
  nodesDestroyNode((SNode*)pNode);
  taosMemoryFree(pTask);
}

TEST(HashJoinExecutor, thetaEmitsMultipleUnmatchedRowsAcrossCalls) {
  SExecTaskInfo* pTask = hjtCreateTaskInfo("HashJoinExecutor.thetaEmitsMultipleUnmatchedRowsAcrossCalls");
  ASSERT_NE(pTask, nullptr);
  std::vector<std::vector<SHjtRow>> left = {{{1000, 1, 10, false}, {1001, 2, 20, false}}};
  std::vector<std::vector<SHjtRow>> right = {{{2000, 3, 300, false}}};
  SOperatorInfo* downstream[] = {
      hjtCreateSourceOperator(HJT_LEFT_BLK_ID, left, pTask),
      hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, right, pTask),
  };
  if (downstream[0] == nullptr || downstream[1] == nullptr) {
    EXPECT_NE(downstream[0], nullptr);
    EXPECT_NE(downstream[1], nullptr);
    if (downstream[0] != nullptr) destroyOperator(downstream[0]);
    if (downstream[1] != nullptr) destroyOperator(downstream[1]);
    taosMemoryFree(pTask);
    return;
  }
  SThetaJoinPhysiNode* pNode = hjtCreateThetaJoinNode(JOIN_TYPE_FULL, JOIN_STYPE_OUTER);
  if (pNode == nullptr) {
    destroyOperator(downstream[0]);
    destroyOperator(downstream[1]);
    taosMemoryFree(pTask);
    return;
  }
  pNode->pFullOnCond = hjtCreateRightValueEqualsCond(100);
  SOperatorInfo* pJoin = nullptr;
  if (createThetaJoinOperatorInfo(downstream, 2, pNode, pTask, &pJoin) != TSDB_CODE_SUCCESS) {
    ADD_FAILURE() << "failed to create theta join operator";
    nodesDestroyNode((SNode*)pNode);
    taosMemoryFree(pTask);
    return;
  }
  int32_t blockNum = 0;
  hjtExpectRows(hjtDrain(pJoin, &blockNum), {
      "1000|1|10|NULL|NULL|NULL",
      "1001|2|20|NULL|NULL|NULL",
      "NULL|NULL|NULL|2000|3|300",
  });
  EXPECT_EQ(blockNum, 3);
  destroyOperator(pJoin);
  nodesDestroyNode((SNode*)pNode);
  taosMemoryFree(pTask);
}

TEST(HashJoinExecutor, leftAntiKeepsUnmatchedProbeRows) {
  int32_t blockNum = 0;
  std::vector<std::string> actual =
      hjtRunHashJoin(JOIN_TYPE_LEFT, JOIN_STYPE_ANTI, hjtDefaultLeftBlocks(), hjtDefaultRightBlocks(), 0, &blockNum,
                     "HashJoinExecutor.leftAntiKeepsUnmatchedProbeRows");
  hjtExpectRows(actual, {
                            "1002|2|20|NULL|NULL|NULL",
                            "1003|NULL|30|NULL|NULL|NULL",
                        });
  EXPECT_EQ(blockNum, 1);
}

TEST(HashJoinExecutor, rightAntiKeepsUnmatchedProbeRows) {
  int32_t blockNum = 0;
  std::vector<std::string> actual =
      hjtRunHashJoin(JOIN_TYPE_RIGHT, JOIN_STYPE_ANTI, hjtDefaultLeftBlocks(), hjtDefaultRightBlocks(), 0, &blockNum,
                     "HashJoinExecutor.rightAntiKeepsUnmatchedProbeRows");
  hjtExpectRows(actual, {
                            "NULL|NULL|NULL|2002|3|300",
                            "NULL|NULL|NULL|2003|NULL|400",
                        });
  EXPECT_EQ(blockNum, 1);
}

TEST(HashJoinExecutor, fullOuterDuplicateAndUnmatchedRows) {
  int32_t blockNum = 0;
  std::vector<std::string> actual =
      hjtRunHashJoin(JOIN_TYPE_FULL, JOIN_STYPE_OUTER, hjtDefaultLeftBlocks(), hjtDefaultRightBlocks(), 0, &blockNum,
                     "HashJoinExecutor.fullOuterDuplicateAndUnmatchedRows");
  std::vector<std::string> expected = {
      "1000|1|10|2000|1|100",
      "1000|1|10|2001|1|101",
      "1001|1|11|2000|1|100",
      "1001|1|11|2001|1|101",
      "1002|2|20|NULL|NULL|NULL",
      "1003|NULL|30|NULL|NULL|NULL",
      "NULL|NULL|NULL|2002|3|300",
      "NULL|NULL|NULL|2003|NULL|400",
  };

  hjtExpectRows(actual, expected);
  EXPECT_EQ(blockNum, 1);
}

TEST(HashJoinExecutor, fullOuterCopiesDuplicateUnmatchedBuildKeys) {
  std::vector<std::vector<SHjtRow>> leftBlocks = {{
      {1000, 1, 10, false},
      {1001, 1, 11, false},
      {1002, 1, 12, false},
  }};
  std::vector<std::vector<SHjtRow>> rightBlocks = {{{2000, 1, 999, false}}};

  int32_t blockNum = 0;
  std::vector<std::string> actual = hjtRunHashJoin(
      JOIN_TYPE_FULL, JOIN_STYPE_OUTER, leftBlocks, rightBlocks, 0, &blockNum,
      "HashJoinExecutor.fullOuterCopiesDuplicateUnmatchedBuildKeys", 0, hjtCreateRightValueEqualsCond(100), 1, 10);
  hjtExpectRows(actual, {
                            "1000|1|10|NULL|NULL|NULL",
                            "1001|1|11|NULL|NULL|NULL",
                            "1002|1|12|NULL|NULL|NULL",
                            "NULL|NULL|NULL|2000|1|999",
                        });
  EXPECT_EQ(blockNum, 1);
}

TEST(HashJoinExecutor, fullOuterSplitsRowsAcrossSmallResultBlocks) {
  int32_t blockNum = 0;
  std::vector<std::string> actual =
      hjtRunHashJoin(JOIN_TYPE_FULL, JOIN_STYPE_OUTER, hjtDefaultLeftBlocks(), hjtDefaultRightBlocks(), 0, &blockNum,
                     "HashJoinExecutor.fullOuterSplitsRowsAcrossSmallResultBlocks", 2);
  std::vector<std::string> expected = {
      "1000|1|10|2000|1|100",
      "1000|1|10|2001|1|101",
      "1001|1|11|2000|1|100",
      "1001|1|11|2001|1|101",
      "1002|2|20|NULL|NULL|NULL",
      "1003|NULL|30|NULL|NULL|NULL",
      "NULL|NULL|NULL|2002|3|300",
      "NULL|NULL|NULL|2003|NULL|400",
  };

  hjtExpectRows(actual, expected);
  EXPECT_GT(blockNum, 1);
}

TEST(HashJoinExecutor, fullOuterLimitStopsAfterResultLimitReached) {
  int32_t blockNum = 0;
  std::vector<std::string> actual =
      hjtRunHashJoin(JOIN_TYPE_FULL, JOIN_STYPE_OUTER, hjtDefaultLeftBlocks(), hjtDefaultRightBlocks(), 2, &blockNum,
                     "HashJoinExecutor.fullOuterLimitStopsAfterResultLimitReached");

  EXPECT_EQ(actual.size(), 2);
  EXPECT_EQ(blockNum, 1);
}

TEST(HashJoinExecutor, fullOuterLimitStopsDuringUnmatchedBuildBatch) {
  std::vector<std::vector<SHjtRow>> leftBlocks = {{
      {1000, 1, 10, false},
      {1001, 1, 11, false},
      {1002, 1, 12, false},
      {1003, 1, 13, false},
      {1004, 2, 20, false},
  }};
  std::vector<std::vector<SHjtRow>> rightBlocks = {{{2000, 2, 200, false}}};

  int32_t blockNum = 0;
  std::vector<std::string> actual = hjtRunHashJoin(
      JOIN_TYPE_FULL, JOIN_STYPE_OUTER, leftBlocks, rightBlocks, 2, &blockNum,
      "HashJoinExecutor.fullOuterLimitStopsDuringUnmatchedBuildBatch", 0, nullptr, 1, 10);

  ASSERT_EQ(actual.size(), 2);
  EXPECT_NE(std::find(actual.begin(), actual.end(), "1004|2|20|2000|2|200"), actual.end());
  EXPECT_EQ(blockNum, 2);
}

TEST(HashJoinExecutor, buildSideErrorPropagatesAndOperatorCanBeDestroyed) {
  SExecTaskInfo* pTask = hjtCreateTaskInfo("HashJoinExecutor.buildSideErrorPropagatesAndOperatorCanBeDestroyed");
  SOperatorInfo* pLeft = hjtCreateSourceOperator(HJT_LEFT_BLK_ID, hjtDefaultLeftBlocks(), pTask);
  SOperatorInfo* pRight =
      hjtCreateFailingSourceOperator(HJT_RIGHT_BLK_ID, hjtDefaultRightBlocks(), pTask, 0, TSDB_CODE_TSC_INTERNAL_ERROR);
  SOperatorInfo* downstream[] = {pLeft, pRight};
  SHashJoinPhysiNode* pJoinNode = hjtCreateHashJoinNode(JOIN_TYPE_LEFT, JOIN_STYPE_OUTER, 4, 4, 0);

  SOperatorInfo* pJoin = nullptr;
  ASSERT_EQ(createHashJoinOperatorInfo(downstream, 2, pJoinNode, pTask, &pJoin), TSDB_CODE_SUCCESS);
  ASSERT_NE(pJoin, nullptr);

  hjtExpectHashJoinJumpCode(pJoin, pTask, TSDB_CODE_TSC_INTERNAL_ERROR);

  destroyOperator(pJoin);
  nodesDestroyNode(reinterpret_cast<SNode*>(pJoinNode));
  taosMemoryFree(pTask);
}

TEST(HashJoinExecutor, probeSideErrorPropagatesAndOperatorCanBeDestroyed) {
  SExecTaskInfo* pTask = hjtCreateTaskInfo("HashJoinExecutor.probeSideErrorPropagatesAndOperatorCanBeDestroyed");
  SOperatorInfo* pLeft =
      hjtCreateFailingSourceOperator(HJT_LEFT_BLK_ID, hjtDefaultLeftBlocks(), pTask, 0, TSDB_CODE_TSC_INTERNAL_ERROR);
  SOperatorInfo* pRight = hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, hjtDefaultRightBlocks(), pTask);
  SOperatorInfo* downstream[] = {pLeft, pRight};
  SHashJoinPhysiNode* pJoinNode = hjtCreateHashJoinNode(JOIN_TYPE_LEFT, JOIN_STYPE_OUTER, 4, 4, 0);

  SOperatorInfo* pJoin = nullptr;
  ASSERT_EQ(createHashJoinOperatorInfo(downstream, 2, pJoinNode, pTask, &pJoin), TSDB_CODE_SUCCESS);
  ASSERT_NE(pJoin, nullptr);

  hjtExpectHashJoinJumpCode(pJoin, pTask, TSDB_CODE_TSC_INTERNAL_ERROR);

  destroyOperator(pJoin);
  nodesDestroyNode(reinterpret_cast<SNode*>(pJoinNode));
  taosMemoryFree(pTask);
}

TEST(HashJoinExecutor, killedTaskPropagatesAndOperatorCanBeDestroyed) {
  SExecTaskInfo* pTask = hjtCreateTaskInfo("HashJoinExecutor.killedTaskPropagatesAndOperatorCanBeDestroyed");
  SOperatorInfo* pLeft = hjtCreateSourceOperator(HJT_LEFT_BLK_ID, hjtDefaultLeftBlocks(), pTask);
  SOperatorInfo* pRight = hjtCreateSourceOperator(HJT_RIGHT_BLK_ID, hjtDefaultRightBlocks(), pTask);
  SOperatorInfo* downstream[] = {pLeft, pRight};
  SHashJoinPhysiNode* pJoinNode = hjtCreateHashJoinNode(JOIN_TYPE_LEFT, JOIN_STYPE_OUTER, 4, 4, 0);

  SOperatorInfo* pJoin = nullptr;
  ASSERT_EQ(createHashJoinOperatorInfo(downstream, 2, pJoinNode, pTask, &pJoin), TSDB_CODE_SUCCESS);
  ASSERT_NE(pJoin, nullptr);

  pTask->code = TSDB_CODE_TSC_QUERY_KILLED;
  hjtExpectHashJoinJumpCode(pJoin, pTask, TSDB_CODE_TSC_QUERY_KILLED);

  destroyOperator(pJoin);
  nodesDestroyNode(reinterpret_cast<SNode*>(pJoinNode));
  taosMemoryFree(pTask);
}

}  // namespace

int main(int argc, char** argv) {
  taosSeedRand(taosGetTimestampSec());
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

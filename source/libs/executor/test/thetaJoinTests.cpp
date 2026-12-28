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

#include <gtest/gtest.h>

#include <algorithm>
#include <cfloat>
#include <cmath>
#include <cstring>
#include <limits>
#include <string>
#include <vector>

#include "os.h"

#include "executorInt.h"
#include "operator.h"
#include "querytask.h"
#include "tcompare.h"
#include "tdatablock.h"
#include "tdef.h"

extern "C" {
typedef int32_t (*FThetaSortFn)(void* base, int64_t num, int64_t size, const void* param, __ext_compar_fn_t cmp);
void thetaJoinTestSetAllocFailSide(int32_t failSide);
void thetaJoinTestSetSortFailSide(int32_t failSide, FThetaSortFn sortFn);
void thetaJoinTestSetCancelAfterScanWork(int32_t workSteps);
void thetaJoinTestGetStats(const SOperatorInfo* pOperator, bool* pUseSortWindow, bool* pFallbackToNestedLoop,
                           int64_t* pCandidatePairs, bool skippedSort[2]);
}

static int32_t tjtFailingSortStub(void* base, int64_t num, int64_t size, const void* param, __ext_compar_fn_t cmp) {
  (void)base;
  (void)num;
  (void)size;
  (void)param;
  (void)cmp;
  return TSDB_CODE_OUT_OF_MEMORY;
}

namespace {

constexpr int32_t TJT_TS_SLOT = 0;
constexpr int32_t TJT_KEY_SLOT = 1;
constexpr int32_t TJT_VAL_SLOT = 2;
constexpr int32_t TJT_COL_NUM = 3;

// Keep block identities distinct from column slots, as in physical plans.
constexpr int32_t TJT_LEFT_BLK_ID = 7;
constexpr int32_t TJT_RIGHT_BLK_ID = 8;
constexpr int32_t TJT_RES_BLK_ID = 9;

const int32_t tjtColTypes[TJT_COL_NUM] = {TSDB_DATA_TYPE_TIMESTAMP, TSDB_DATA_TYPE_INT, TSDB_DATA_TYPE_INT};

typedef struct {
  int64_t ts;
  int32_t key;
  int32_t value;
} STjtRow;

typedef struct {
  std::vector<SSDataBlock*> blocks;
  int32_t                   nextBlock;
} STjtSourceInfo;

void tjtDestroySource(void* param) {
  STjtSourceInfo* pInfo = static_cast<STjtSourceInfo*>(param);
  if (pInfo == nullptr) {
    return;
  }

  for (SSDataBlock* pBlock : pInfo->blocks) {
    blockDataDestroy(pBlock);
  }

  delete pInfo;
}

int32_t tjtSourceNext(SOperatorInfo* pOperator, SSDataBlock** ppRes) {
  STjtSourceInfo* pInfo = static_cast<STjtSourceInfo*>(pOperator->info);
  if (pInfo->nextBlock >= static_cast<int32_t>(pInfo->blocks.size())) {
    setOperatorCompleted(pOperator);
    *ppRes = nullptr;
    return TSDB_CODE_SUCCESS;
  }

  *ppRes = pInfo->blocks[pInfo->nextBlock++];
  return TSDB_CODE_SUCCESS;
}

SSDataBlock* tjtCreateBlock(int32_t blockId, const std::vector<STjtRow>& rows) {
  SSDataBlock* pBlock = nullptr;
  EXPECT_EQ(createDataBlock(&pBlock), TSDB_CODE_SUCCESS);
  EXPECT_NE(pBlock, nullptr);

  pBlock->info.id.blockId = blockId;
  pBlock->info.calWin.skey = INT64_MIN;
  pBlock->info.calWin.ekey = INT64_MAX;
  pBlock->info.watermark = INT64_MIN;

  for (int32_t i = 0; i < TJT_COL_NUM; ++i) {
    SColumnInfoData col = createColumnInfoData(tjtColTypes[i], tDataTypes[tjtColTypes[i]].bytes, i);
    EXPECT_EQ(blockDataAppendColInfo(pBlock, &col), TSDB_CODE_SUCCESS);
  }

  EXPECT_EQ(blockDataEnsureCapacity(pBlock, rows.size()), TSDB_CODE_SUCCESS);

  for (const STjtRow& row : rows) {
    SColumnInfoData* pTs = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, TJT_TS_SLOT));
    SColumnInfoData* pKey = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, TJT_KEY_SLOT));
    SColumnInfoData* pVal = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, TJT_VAL_SLOT));

    EXPECT_EQ(colDataSetVal(pTs, pBlock->info.rows, reinterpret_cast<const char*>(&row.ts), false), TSDB_CODE_SUCCESS);
    EXPECT_EQ(colDataSetVal(pKey, pBlock->info.rows, reinterpret_cast<const char*>(&row.key), false),
              TSDB_CODE_SUCCESS);
    EXPECT_EQ(colDataSetVal(pVal, pBlock->info.rows, reinterpret_cast<const char*>(&row.value), false),
              TSDB_CODE_SUCCESS);
    pBlock->info.rows++;
  }

  return pBlock;
}

SOperatorInfo* tjtCreateSourceOperator(int32_t blockId, const std::vector<std::vector<STjtRow>>& blocks,
                                       SExecTaskInfo* pTask, int32_t nullBlock = -1, int32_t nullRow = -1,
                                       int32_t nullSlot = -1) {
  STjtSourceInfo* pInfo = new STjtSourceInfo();
  pInfo->nextBlock = 0;
  for (int32_t blockIdx = 0; blockIdx < (int32_t)blocks.size(); ++blockIdx) {
    const std::vector<STjtRow>& rows = blocks[blockIdx];
    SSDataBlock* pBlock = tjtCreateBlock(blockId, rows);
    if (blockIdx == nullBlock && nullRow >= 0 && nullRow < (int32_t)rows.size() && nullSlot >= 0) {
      SColumnInfoData* pCol = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, nullSlot));
      int32_t dummy = 0;
      EXPECT_EQ(colDataSetVal(pCol, nullRow, reinterpret_cast<const char*>(&dummy), true), TSDB_CODE_SUCCESS);
    }
    pInfo->blocks.push_back(pBlock);
  }

  SOperatorInfo* pOperator = static_cast<SOperatorInfo*>(taosMemoryCalloc(1, sizeof(SOperatorInfo)));
  EXPECT_NE(pOperator, nullptr);
  initOperatorCostInfo(pOperator);
  setOperatorInfo(pOperator, "ThetaJoinTestSource", QUERY_NODE_PHYSICAL_PLAN_ROWSET_SOURCE, false, OP_NOT_OPENED, pInfo,
                  pTask);
  pOperator->resultDataBlockId = blockId;
  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, tjtSourceNext, nullptr, tjtDestroySource, optrDefaultBufFn,
                                         nullptr, optrDefaultGetNextExtFn, nullptr);
  return pOperator;
}

SColumnNode* tjtCreateColumn(int32_t blockId, int32_t slotId) {
  SColumnNode* pCol = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode**>(&pCol)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pCol, nullptr);
  pCol->dataBlockId = blockId;
  pCol->slotId = slotId;
  pCol->node.resType.type = tjtColTypes[slotId % TJT_COL_NUM];
  pCol->node.resType.bytes = tDataTypes[pCol->node.resType.type].bytes;
  return pCol;
}

void tjtAppendTarget(SThetaJoinPhysiNode* pJoin, int32_t srcBlockId, int32_t srcSlotId, int32_t dstSlotId) {
  STargetNode* pTarget = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_TARGET, reinterpret_cast<SNode**>(&pTarget)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pTarget, nullptr);

  pTarget->dataBlockId = TJT_RES_BLK_ID;
  pTarget->slotId = dstSlotId;
  pTarget->pExpr = reinterpret_cast<SNode*>(tjtCreateColumn(srcBlockId, srcSlotId));

  EXPECT_EQ(nodesListMakeStrictAppend(&pJoin->pTargets, reinterpret_cast<SNode*>(pTarget)), TSDB_CODE_SUCCESS);
}

void tjtCreateOutputDesc(SThetaJoinPhysiNode* pJoin) {
  SDataBlockDescNode* pDesc = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_DATABLOCK_DESC, reinterpret_cast<SNode**>(&pDesc)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pDesc, nullptr);
  pDesc->dataBlockId = TJT_RES_BLK_ID;

  int32_t totalRowSize = 0;
  for (int32_t i = 0; i < TJT_COL_NUM * 2; ++i) {
    int32_t        srcSlot = i % TJT_COL_NUM;
    SSlotDescNode* pSlot = nullptr;
    EXPECT_EQ(nodesMakeNode(QUERY_NODE_SLOT_DESC, reinterpret_cast<SNode**>(&pSlot)), TSDB_CODE_SUCCESS);
    EXPECT_NE(pSlot, nullptr);
    pSlot->slotId = i;
    pSlot->dataType.type = tjtColTypes[srcSlot];
    pSlot->dataType.bytes = tDataTypes[tjtColTypes[srcSlot]].bytes;
    totalRowSize += pSlot->dataType.bytes;
    EXPECT_EQ(nodesListMakeStrictAppend(&pDesc->pSlots, reinterpret_cast<SNode*>(pSlot)), TSDB_CODE_SUCCESS);
  }

  pDesc->totalRowSize = totalRowSize;
  pDesc->outputRowSize = totalRowSize;
  pJoin->node.pOutputDataBlockDesc = pDesc;
}

constexpr int32_t TJT_COUNT_SLOT = TJT_COL_NUM * 2;

// Append the count-only output slot: one BIGINT column holding the joined row count.
void tjtEnableCountOnly(SThetaJoinPhysiNode* pJoin) {
  SSlotDescNode* pSlot = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_SLOT_DESC, reinterpret_cast<SNode**>(&pSlot)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pSlot, nullptr);
  pSlot->slotId = TJT_COUNT_SLOT;
  pSlot->dataType.type = TSDB_DATA_TYPE_BIGINT;
  pSlot->dataType.bytes = tDataTypes[TSDB_DATA_TYPE_BIGINT].bytes;
  EXPECT_EQ(nodesListMakeStrictAppend(&pJoin->node.pOutputDataBlockDesc->pSlots,
                                      reinterpret_cast<SNode*>(pSlot)),
            TSDB_CODE_SUCCESS);
  pJoin->node.pOutputDataBlockDesc->totalRowSize += pSlot->dataType.bytes;
  pJoin->node.pOutputDataBlockDesc->outputRowSize += pSlot->dataType.bytes;
  pJoin->countOnly = true;
  pJoin->countSlotId = TJT_COUNT_SLOT;
}

// Builds "left.key == right.key" over the joined output block, which is what
// the theta operator runs its ON filter against.
SNode* tjtCreateKeyEqualCond() {
  SOperatorNode* pOp = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_OPERATOR, reinterpret_cast<SNode**>(&pOp)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pOp, nullptr);
  pOp->opType = OP_TYPE_EQUAL;
  pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  pOp->pLeft = reinterpret_cast<SNode*>(tjtCreateColumn(TJT_RES_BLK_ID, TJT_KEY_SLOT));
  pOp->pRight = reinterpret_cast<SNode*>(tjtCreateColumn(TJT_RES_BLK_ID, TJT_COL_NUM + TJT_KEY_SLOT));
  return reinterpret_cast<SNode*>(pOp);
}

SThetaJoinPhysiNode* tjtCreateThetaJoinNode(EJoinType joinType, EJoinSubType subType, SNode* pFullOnCond) {
  SThetaJoinPhysiNode* pJoin = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN, reinterpret_cast<SNode**>(&pJoin)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pJoin, nullptr);

  pJoin->joinType = joinType;
  pJoin->subType = subType;
  // The physical planner uses these compatibility fields for child block ids.
  pJoin->leftPrimSlotId = TJT_LEFT_BLK_ID;
  pJoin->rightPrimSlotId = TJT_RIGHT_BLK_ID;
  pJoin->timeRange.skey = INT64_MIN;
  pJoin->timeRange.ekey = INT64_MAX;
  pJoin->pFullOnCond = pFullOnCond;

  int32_t dstSlot = 0;
  for (int32_t slot = 0; slot < TJT_COL_NUM; ++slot) {
    tjtAppendTarget(pJoin, TJT_LEFT_BLK_ID, slot, dstSlot++);
  }
  for (int32_t slot = 0; slot < TJT_COL_NUM; ++slot) {
    tjtAppendTarget(pJoin, TJT_RIGHT_BLK_ID, slot, dstSlot++);
  }
  tjtCreateOutputDesc(pJoin);

  return pJoin;
}

SExecTaskInfo* tjtCreateTaskInfo(const char* taskId) {
  SExecTaskInfo* pTask = static_cast<SExecTaskInfo*>(taosMemoryCalloc(1, sizeof(SExecTaskInfo)));
  EXPECT_NE(pTask, nullptr);
  pTask->id.str = const_cast<char*>(taskId);
  return pTask;
}

std::string tjtCellToString(SSDataBlock* pBlock, int32_t slot, int32_t row) {
  SColumnInfoData* pCol = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, slot));
  if (colDataIsNull_s(pCol, row)) {
    return "NULL";
  }

  if (tjtColTypes[slot % TJT_COL_NUM] == TSDB_DATA_TYPE_TIMESTAMP) {
    return std::to_string(*reinterpret_cast<int64_t*>(colDataGetData(pCol, row)));
  }

  return std::to_string(*reinterpret_cast<int32_t*>(colDataGetData(pCol, row)));
}

std::string tjtRowToString(SSDataBlock* pBlock, int32_t row) {
  std::string value;
  for (int32_t slot = 0; slot < TJT_COL_NUM * 2; ++slot) {
    if (slot > 0) {
      value += "|";
    }
    value += tjtCellToString(pBlock, slot, row);
  }
  return value;
}

std::vector<std::string> tjtDrain(SOperatorInfo* pOperator) {
  std::vector<std::string> rows;

  while (true) {
    SSDataBlock* pBlock = nullptr;
    int32_t      code = pOperator->fpSet.getNextFn(pOperator, &pBlock);
    EXPECT_EQ(code, TSDB_CODE_SUCCESS);
    if (code != TSDB_CODE_SUCCESS || pBlock == nullptr) {
      break;
    }

    for (int32_t i = 0; i < pBlock->info.rows; ++i) {
      rows.push_back(tjtRowToString(pBlock, i));
    }
  }

  std::sort(rows.begin(), rows.end());
  return rows;
}

std::vector<std::string> tjtRunThetaJoin(EJoinType joinType, EJoinSubType subType,
                                         const std::vector<std::vector<STjtRow>>& leftBlocks,
                                         const std::vector<std::vector<STjtRow>>& rightBlocks, const char* taskId,
                                         SNode* pConditions = nullptr) {
  SExecTaskInfo* pTask = tjtCreateTaskInfo(taskId);
  SOperatorInfo* pLeft = tjtCreateSourceOperator(TJT_LEFT_BLK_ID, leftBlocks, pTask);
  SOperatorInfo* pRight = tjtCreateSourceOperator(TJT_RIGHT_BLK_ID, rightBlocks, pTask);
  SOperatorInfo* downstream[] = {pLeft, pRight};

  SThetaJoinPhysiNode* pJoinNode = tjtCreateThetaJoinNode(joinType, subType, tjtCreateKeyEqualCond());
  pJoinNode->node.pConditions = pConditions;

  SOperatorInfo* pJoin = nullptr;
  EXPECT_EQ(createThetaJoinOperatorInfo(downstream, 2, pJoinNode, pTask, &pJoin), TSDB_CODE_SUCCESS);
  EXPECT_NE(pJoin, nullptr);

  std::vector<std::string> actual;
  if (pJoin != nullptr) {
    actual = tjtDrain(pJoin);
    destroyOperator(pJoin);
  } else {
    destroyOperator(pLeft);
    destroyOperator(pRight);
  }

  nodesDestroyNode(reinterpret_cast<SNode*>(pJoinNode));
  taosMemoryFree(pTask);
  return actual;
}

struct TjtCrossResult {
  std::vector<std::string> rows;
  std::vector<int32_t> blockRows;
};

TjtCrossResult tjtRunThetaCrossJoin(const std::vector<std::vector<STjtRow>>& leftBlocks,
                                    const std::vector<std::vector<STjtRow>>& rightBlocks, const char* taskId,
                                    int32_t nullBlock = -1, int32_t nullRow = -1, int32_t nullSlot = -1) {
  SExecTaskInfo* pTask = tjtCreateTaskInfo(taskId);
  SOperatorInfo* pLeft = tjtCreateSourceOperator(TJT_LEFT_BLK_ID, leftBlocks, pTask);
  SOperatorInfo* pRight = tjtCreateSourceOperator(TJT_RIGHT_BLK_ID, rightBlocks, pTask, nullBlock, nullRow, nullSlot);
  SOperatorInfo* downstream[] = {pLeft, pRight};
  SThetaJoinPhysiNode* pJoinNode = tjtCreateThetaJoinNode(JOIN_TYPE_INNER, JOIN_STYPE_NONE, nullptr);
  SOperatorInfo* pJoin = nullptr;
  EXPECT_EQ(createThetaJoinOperatorInfo(downstream, 2, pJoinNode, pTask, &pJoin), TSDB_CODE_SUCCESS);
  EXPECT_NE(pJoin, nullptr);
  TjtCrossResult result;
  if (pJoin != nullptr) {
    while (true) {
      SSDataBlock* pBlock = nullptr;
      int32_t code = pJoin->fpSet.getNextFn(pJoin, &pBlock);
      EXPECT_EQ(code, TSDB_CODE_SUCCESS);
      if (code != TSDB_CODE_SUCCESS || pBlock == nullptr) break;
      result.blockRows.push_back(pBlock->info.rows);
      for (int32_t i = 0; i < pBlock->info.rows; ++i) {
        result.rows.push_back(tjtRowToString(pBlock, i));
      }
    }
    destroyOperator(pJoin);
  } else {
    destroyOperator(pLeft);
    destroyOperator(pRight);
  }
  nodesDestroyNode(reinterpret_cast<SNode*>(pJoinNode));
  taosMemoryFree(pTask);
  std::sort(result.rows.begin(), result.rows.end());
  return result;
}

int64_t tjtRunThetaJoinCount(EJoinType joinType, EJoinSubType subType, SNode* pFullOnCond, SNode* pConditions,
                             const std::vector<std::vector<STjtRow>>& leftBlocks,
                             const std::vector<std::vector<STjtRow>>& rightBlocks, const char* taskId) {
  SExecTaskInfo* pTask = tjtCreateTaskInfo(taskId);
  SOperatorInfo* pLeft = tjtCreateSourceOperator(TJT_LEFT_BLK_ID, leftBlocks, pTask);
  SOperatorInfo* pRight = tjtCreateSourceOperator(TJT_RIGHT_BLK_ID, rightBlocks, pTask);
  SOperatorInfo* downstream[] = {pLeft, pRight};

  SThetaJoinPhysiNode* pJoinNode = tjtCreateThetaJoinNode(joinType, subType, pFullOnCond);
  pJoinNode->node.pConditions = pConditions;
  tjtEnableCountOnly(pJoinNode);

  SOperatorInfo* pJoin = nullptr;
  EXPECT_EQ(createThetaJoinOperatorInfo(downstream, 2, pJoinNode, pTask, &pJoin), TSDB_CODE_SUCCESS);
  EXPECT_NE(pJoin, nullptr);

  int64_t count = -1;
  if (pJoin != nullptr) {
    int32_t      blockNum = 0;
    SSDataBlock* pBlock = nullptr;
    while (pJoin->fpSet.getNextFn(pJoin, &pBlock) == TSDB_CODE_SUCCESS && pBlock != nullptr) {
      ++blockNum;
      EXPECT_EQ(pBlock->info.rows, 1);
      SColumnInfoData* pCol = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, TJT_COUNT_SLOT));
      EXPECT_NE(pCol, nullptr);
      if (pCol != nullptr) {
        count = *reinterpret_cast<int64_t*>(colDataGetData(pCol, 0));
      }
    }
    EXPECT_EQ(blockNum, 1);
    destroyOperator(pJoin);
  } else {
    destroyOperator(pLeft);
    destroyOperator(pRight);
  }

  nodesDestroyNode(reinterpret_cast<SNode*>(pJoinNode));
  taosMemoryFree(pTask);
  return count;
}

}  // namespace

TEST(thetaJoinTest, innerJoinTakesEachColumnFromItsOwnInput) {
  std::vector<std::vector<STjtRow>> left = {{
      {1000, 1, 11},
      {1001, 2, 22},
  }};
  std::vector<std::vector<STjtRow>> right = {{
      {2000, 1, 111},
      {2001, 3, 333},
  }};

  std::vector<std::string> actual =
      tjtRunThetaJoin(JOIN_TYPE_INNER, JOIN_STYPE_NONE, left, right, "thetaInnerProvenance");

  std::vector<std::string> expected = {"1000|1|11|2000|1|111"};
  EXPECT_EQ(actual, expected);
}

TEST(thetaJoinTest, leftOuterJoinEmitsUnmatchedRowsAcrossInputBlocks) {
  std::vector<std::vector<STjtRow>> left = {
      {{1000, 1, 11}, {1001, 2, 22}},
      {{1002, 3, 33}, {1003, 4, 44}},
      {{1004, 5, 55}, {1005, 6, 66}},
  };
  std::vector<std::vector<STjtRow>> right = {{
      {2000, 2, 222},
      {2001, 5, 555},
      {2002, 6, 666},
  }};

  auto actual = tjtRunThetaJoin(JOIN_TYPE_LEFT, JOIN_STYPE_OUTER, left,
                                right, "thetaMultiBlockOuter");
  std::vector<std::string> expected = {
      "1000|1|11|NULL|NULL|NULL",
      "1001|2|22|2000|2|222",
      "1002|3|33|NULL|NULL|NULL",
      "1003|4|44|NULL|NULL|NULL",
      "1004|5|55|2001|5|555",
      "1005|6|66|2002|6|666",
  };
  EXPECT_EQ(actual, expected);
}

TEST(thetaJoinTest, antiJoinEmitsOnlyUnmatchedLeftRows) {
  std::vector<std::vector<STjtRow>> left = {{
      {1000, 1, 11},
      {1001, 2, 22},
      {1002, 3, 33},
  }};
  std::vector<std::vector<STjtRow>> right = {{
      {2000, 2, 222},
  }};

  std::vector<std::string> actual = tjtRunThetaJoin(JOIN_TYPE_LEFT, JOIN_STYPE_ANTI, left, right, "thetaAnti");

  std::vector<std::string> expected = {
      "1000|1|11|NULL|NULL|NULL",
      "1002|3|33|NULL|NULL|NULL",
  };
  EXPECT_EQ(actual, expected);
}

TEST(thetaJoinTest, innerJoinMatchesAcrossMultipleDownstreamBlocks) {
  std::vector<std::vector<STjtRow>> left = {
      {{1000, 1, 11}},
      {{1001, 2, 22}},
      {{1002, 3, 33}},
  };
  std::vector<std::vector<STjtRow>> right = {
      {{2000, 3, 333}},
      {{2001, 1, 111}},
  };

  std::vector<std::string> actual =
      tjtRunThetaJoin(JOIN_TYPE_INNER, JOIN_STYPE_NONE, left, right, "thetaMultiBlock");

  std::vector<std::string> expected = {
      "1000|1|11|2001|1|111",
      "1002|3|33|2000|3|333",
  };
  EXPECT_EQ(actual, expected);
}

// left.value > threshold over the joined output block.
SNode* tjtCreateLeftValueGreaterCond(int32_t threshold) {
  SOperatorNode* pOp = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_OPERATOR, reinterpret_cast<SNode**>(&pOp)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pOp, nullptr);
  pOp->opType = OP_TYPE_GREATER_THAN;
  pOp->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pOp->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_BOOL].bytes;
  pOp->pLeft = reinterpret_cast<SNode*>(tjtCreateColumn(TJT_RES_BLK_ID, TJT_VAL_SLOT));

  SValueNode* pVal = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_VALUE, reinterpret_cast<SNode**>(&pVal)), TSDB_CODE_SUCCESS);
  EXPECT_NE(pVal, nullptr);
  pVal->node.resType.type = TSDB_DATA_TYPE_INT;
  pVal->node.resType.bytes = tDataTypes[TSDB_DATA_TYPE_INT].bytes;
  EXPECT_EQ(nodesSetValueNodeValue(pVal, &threshold), TSDB_CODE_SUCCESS);
  pVal->translate = true;
  pOp->pRight = reinterpret_cast<SNode*>(pVal);
  return reinterpret_cast<SNode*>(pOp);
}

TEST(thetaJoinTest, countOnlyInnerCrossJoin) {
  std::vector<std::vector<STjtRow>> left = {{{1000, 1, 11}, {1001, 2, 22}}, {{1002, 3, 33}}};
  std::vector<std::vector<STjtRow>> right = {{{2000, 4, 44}}, {{2001, 5, 55}}};

  int64_t count = tjtRunThetaJoinCount(JOIN_TYPE_INNER, JOIN_STYPE_NONE, nullptr, nullptr, left, right,
                                       "thetaCountCrossInner");
  EXPECT_EQ(count, 6);
}

TEST(thetaJoinTest, countOnlyLeftOuterCrossJoin) {
  std::vector<std::vector<STjtRow>> left = {{{1000, 1, 11}, {1001, 2, 22}, {1002, 3, 33}}};
  std::vector<std::vector<STjtRow>> right = {{{2000, 4, 44}}};

  int64_t count = tjtRunThetaJoinCount(JOIN_TYPE_LEFT, JOIN_STYPE_OUTER, nullptr, nullptr, left, right,
                                       "thetaCountCrossLeftMatched");
  EXPECT_EQ(count, 3);

  std::vector<std::vector<STjtRow>> emptyRight;
  count = tjtRunThetaJoinCount(JOIN_TYPE_LEFT, JOIN_STYPE_OUTER, nullptr, nullptr, left, emptyRight,
                               "thetaCountCrossLeftUnmatched");
  EXPECT_EQ(count, 3);

  std::vector<std::vector<STjtRow>> emptyLeft;
  count = tjtRunThetaJoinCount(JOIN_TYPE_LEFT, JOIN_STYPE_OUTER, nullptr, nullptr, emptyLeft, right,
                               "thetaCountCrossLeftEmpty");
  EXPECT_EQ(count, 0);
}

TEST(thetaJoinTest, countOnlyRightAndFullCrossJoin) {
  std::vector<std::vector<STjtRow>> left = {{{1000, 1, 11}}};
  std::vector<std::vector<STjtRow>> right = {{{2000, 4, 44}, {2001, 5, 55}}};
  std::vector<std::vector<STjtRow>> empty;

  int64_t count = tjtRunThetaJoinCount(JOIN_TYPE_RIGHT, JOIN_STYPE_OUTER, nullptr, nullptr, left, right,
                                       "thetaCountCrossRightMatched");
  EXPECT_EQ(count, 2);

  count = tjtRunThetaJoinCount(JOIN_TYPE_RIGHT, JOIN_STYPE_OUTER, nullptr, nullptr, empty, right,
                               "thetaCountCrossRightUnmatched");
  EXPECT_EQ(count, 2);

  count = tjtRunThetaJoinCount(JOIN_TYPE_FULL, JOIN_STYPE_OUTER, nullptr, nullptr, left, right,
                               "thetaCountCrossFullMatched");
  EXPECT_EQ(count, 2);

  count = tjtRunThetaJoinCount(JOIN_TYPE_FULL, JOIN_STYPE_OUTER, nullptr, nullptr, empty, right,
                               "thetaCountCrossFullRightOnly");
  EXPECT_EQ(count, 2);

  count = tjtRunThetaJoinCount(JOIN_TYPE_FULL, JOIN_STYPE_OUTER, nullptr, nullptr, left, empty,
                               "thetaCountCrossFullLeftOnly");
  EXPECT_EQ(count, 1);
}

TEST(thetaJoinTest, countOnlySemiAndAntiCrossJoin) {
  std::vector<std::vector<STjtRow>> left = {{{1000, 1, 11}, {1001, 2, 22}, {1002, 3, 33}}};
  std::vector<std::vector<STjtRow>> right = {{{2000, 4, 44}}};
  std::vector<std::vector<STjtRow>> empty;

  int64_t count = tjtRunThetaJoinCount(JOIN_TYPE_LEFT, JOIN_STYPE_SEMI, nullptr, nullptr, left, right,
                                       "thetaCountCrossSemi");
  EXPECT_EQ(count, 3);

  count = tjtRunThetaJoinCount(JOIN_TYPE_LEFT, JOIN_STYPE_SEMI, nullptr, nullptr, left, empty,
                               "thetaCountCrossSemiEmpty");
  EXPECT_EQ(count, 0);

  count = tjtRunThetaJoinCount(JOIN_TYPE_LEFT, JOIN_STYPE_ANTI, nullptr, nullptr, left, right,
                               "thetaCountCrossAnti");
  EXPECT_EQ(count, 0);

  count = tjtRunThetaJoinCount(JOIN_TYPE_LEFT, JOIN_STYPE_ANTI, nullptr, nullptr, left, empty,
                               "thetaCountCrossAntiEmpty");
  EXPECT_EQ(count, 3);
}

TEST(thetaJoinTest, countOnlyWithOnConditionMatchesRowMode) {
  std::vector<std::vector<STjtRow>> left = {
      {{1000, 1, 11}, {1001, 2, 22}},
      {{1002, 3, 33}, {1003, 4, 44}},
  };
  std::vector<std::vector<STjtRow>> right = {{{2000, 2, 222}, {2001, 9, 999}}};

  // Valid theta combinations: INNER, LEFT/RIGHT outer, and LEFT/RIGHT semi/anti.
  const struct {
    EJoinType    joinType;
    EJoinSubType subType;
  } cases[] = {
      {JOIN_TYPE_INNER, JOIN_STYPE_NONE},
      {JOIN_TYPE_LEFT, JOIN_STYPE_OUTER},
      {JOIN_TYPE_RIGHT, JOIN_STYPE_OUTER},
      {JOIN_TYPE_LEFT, JOIN_STYPE_SEMI},
      {JOIN_TYPE_LEFT, JOIN_STYPE_ANTI},
      {JOIN_TYPE_RIGHT, JOIN_STYPE_SEMI},
      {JOIN_TYPE_RIGHT, JOIN_STYPE_ANTI},
  };
  for (const auto& c : cases) {
    std::vector<std::string> rows = tjtRunThetaJoin(c.joinType, c.subType, left, right, "thetaCountOnRow");
    int64_t count = tjtRunThetaJoinCount(c.joinType, c.subType, tjtCreateKeyEqualCond(), nullptr, left, right,
                                         "thetaCountOn");
    EXPECT_EQ(count, static_cast<int64_t>(rows.size())) << c.joinType << "/" << c.subType;
  }
}

TEST(thetaJoinTest, countOnlyWithFinalFilterMatchesRowMode) {
  std::vector<std::vector<STjtRow>> left = {{{1000, 1, 11}, {1001, 2, 22}, {1002, 3, 33}}};
  std::vector<std::vector<STjtRow>> right = {{{2000, 4, 44}, {2001, 5, 55}}};

  // No ON condition: every pair is a match; the final filter keeps left.value > 15.
  int64_t count = tjtRunThetaJoinCount(JOIN_TYPE_INNER, JOIN_STYPE_NONE, nullptr,
                                       tjtCreateLeftValueGreaterCond(15), left, right, "thetaCountFinFilter");
  EXPECT_EQ(count, 4);
}

namespace {

struct STjtFloatRow {
  int64_t ts;
  int32_t id;
  bool    isNull;
  double  val;  // cast to float when column type is FLOAT
};

SSDataBlock* tjtCreateFloatBlock(int32_t blockId, uint8_t keyType, const std::vector<STjtFloatRow>& rows) {
  SSDataBlock* pBlock = nullptr;
  EXPECT_EQ(createDataBlock(&pBlock), TSDB_CODE_SUCCESS);
  pBlock->info.id.blockId = blockId;
  pBlock->info.calWin.skey = INT64_MIN;
  pBlock->info.calWin.ekey = INT64_MAX;
  pBlock->info.watermark = INT64_MIN;

  const uint8_t colTypes[3] = {TSDB_DATA_TYPE_TIMESTAMP, TSDB_DATA_TYPE_INT, keyType};
  for (int32_t i = 0; i < 3; ++i) {
    SColumnInfoData col = createColumnInfoData(colTypes[i], tDataTypes[colTypes[i]].bytes, i);
    EXPECT_EQ(blockDataAppendColInfo(pBlock, &col), TSDB_CODE_SUCCESS);
  }
  EXPECT_EQ(blockDataEnsureCapacity(pBlock, rows.size()), TSDB_CODE_SUCCESS);

  auto* pTs = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 0));
  auto* pId = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 1));
  auto* pKey = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, 2));
  for (const STjtFloatRow& row : rows) {
    EXPECT_EQ(colDataSetVal(pTs, pBlock->info.rows, reinterpret_cast<const char*>(&row.ts), false), TSDB_CODE_SUCCESS);
    EXPECT_EQ(colDataSetVal(pId, pBlock->info.rows, reinterpret_cast<const char*>(&row.id), false), TSDB_CODE_SUCCESS);
    if (row.isNull) {
      EXPECT_EQ(colDataSetVal(pKey, pBlock->info.rows, nullptr, true), TSDB_CODE_SUCCESS);
    } else if (keyType == TSDB_DATA_TYPE_FLOAT) {
      float f = static_cast<float>(row.val);
      EXPECT_EQ(colDataSetVal(pKey, pBlock->info.rows, reinterpret_cast<const char*>(&f), false), TSDB_CODE_SUCCESS);
    } else {
      double d = row.val;
      EXPECT_EQ(colDataSetVal(pKey, pBlock->info.rows, reinterpret_cast<const char*>(&d), false), TSDB_CODE_SUCCESS);
    }
    pBlock->info.rows++;
  }
  return pBlock;
}

int32_t tjtFloatSourceReset(SOperatorInfo* pOperator) {
  auto* pInfo = static_cast<STjtSourceInfo*>(pOperator->info);
  pInfo->nextBlock = 0;
  pOperator->status = OP_NOT_OPENED;
  return TSDB_CODE_SUCCESS;
}

SOperatorInfo* tjtCreateFloatSourceOperator(int32_t blockId, uint8_t keyType,
                                            const std::vector<std::vector<STjtFloatRow>>& blocks,
                                            SExecTaskInfo* pTask) {
  auto* pInfo = new STjtSourceInfo();
  pInfo->nextBlock = 0;
  for (const auto& rows : blocks) {
    pInfo->blocks.push_back(tjtCreateFloatBlock(blockId, keyType, rows));
  }
  SOperatorInfo* pOperator = static_cast<SOperatorInfo*>(taosMemoryCalloc(1, sizeof(SOperatorInfo)));
  EXPECT_NE(pOperator, nullptr);
  setOperatorInfo(pOperator, "TjtFloatSource", QUERY_NODE_PHYSICAL_PLAN_TABLE_SCAN, false, OP_NOT_OPENED, pInfo, pTask);
  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, tjtSourceNext, nullptr, tjtDestroySource, optrDefaultBufFn,
                                         nullptr, optrDefaultGetNextExtFn, nullptr);
  setOperatorResetStateFn(pOperator, tjtFloatSourceReset);
  return pOperator;
}

SColumnNode* tjtMakeCol(int64_t blockId, int32_t slotId, uint8_t type) {
  SColumnNode* pCol = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_COLUMN, reinterpret_cast<SNode**>(&pCol)), TSDB_CODE_SUCCESS);
  pCol->dataBlockId = blockId;
  pCol->slotId = slotId;
  pCol->node.resType.type = type;
  pCol->node.resType.bytes = tDataTypes[type].bytes;
  return pCol;
}

SThetaJoinPhysiNode* tjtCreateFloatThetaJoinNode(EJoinType joinType, EJoinSubType subType, uint8_t leftType,
                                                 uint8_t rightType, bool enableSortWindow, bool condInFinFilter = false) {
  SThetaJoinPhysiNode* pJoin = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN, reinterpret_cast<SNode**>(&pJoin)), TSDB_CODE_SUCCESS);
  pJoin->joinType = joinType;
  pJoin->subType = subType;
  pJoin->leftPrimSlotId = TJT_LEFT_BLK_ID;
  pJoin->rightPrimSlotId = TJT_RIGHT_BLK_ID;

  // Output slots: 0=left.id, 1=left.key, 2=right.id, 3=right.key
  auto appendTarget = [&](int64_t srcBlk, int32_t srcSlot, uint8_t type, int32_t dstSlot) {
    STargetNode* pTarget = nullptr;
    EXPECT_EQ(nodesMakeNode(QUERY_NODE_TARGET, reinterpret_cast<SNode**>(&pTarget)), TSDB_CODE_SUCCESS);
    pTarget->slotId = dstSlot;
    pTarget->pExpr = reinterpret_cast<SNode*>(tjtMakeCol(srcBlk, srcSlot, type));
    EXPECT_EQ(nodesListMakeAppend(&pJoin->pTargets, reinterpret_cast<SNode*>(pTarget)), TSDB_CODE_SUCCESS);
  };
  appendTarget(TJT_LEFT_BLK_ID, 1, TSDB_DATA_TYPE_INT, 0);
  appendTarget(TJT_LEFT_BLK_ID, 2, leftType, 1);
  appendTarget(TJT_RIGHT_BLK_ID, 1, TSDB_DATA_TYPE_INT, 2);
  appendTarget(TJT_RIGHT_BLK_ID, 2, rightType, 3);

  SDataBlockDescNode* pDesc = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_DATABLOCK_DESC, reinterpret_cast<SNode**>(&pDesc)), TSDB_CODE_SUCCESS);
  pDesc->dataBlockId = TJT_RES_BLK_ID;
  const uint8_t outTypes[4] = {TSDB_DATA_TYPE_INT, leftType, TSDB_DATA_TYPE_INT, rightType};
  for (int32_t i = 0; i < 4; ++i) {
    SSlotDescNode* pSlot = nullptr;
    EXPECT_EQ(nodesMakeNode(QUERY_NODE_SLOT_DESC, reinterpret_cast<SNode**>(&pSlot)), TSDB_CODE_SUCCESS);
    pSlot->slotId = i;
    pSlot->dataType.type = outTypes[i];
    pSlot->dataType.bytes = tDataTypes[outTypes[i]].bytes;
    EXPECT_EQ(nodesListMakeAppend(&pDesc->pSlots, reinterpret_cast<SNode*>(pSlot)), TSDB_CODE_SUCCESS);
  }
  pJoin->node.pOutputDataBlockDesc = pDesc;

  SOperatorNode* pCond = nullptr;
  EXPECT_EQ(nodesMakeNode(QUERY_NODE_OPERATOR, reinterpret_cast<SNode**>(&pCond)), TSDB_CODE_SUCCESS);
  pCond->opType = OP_TYPE_EQUAL;
  pCond->node.resType.type = TSDB_DATA_TYPE_BOOL;
  pCond->node.resType.bytes = sizeof(int8_t);
  pCond->pLeft = reinterpret_cast<SNode*>(tjtMakeCol(TJT_RES_BLK_ID, 1, leftType));
  pCond->pRight = reinterpret_cast<SNode*>(tjtMakeCol(TJT_RES_BLK_ID, 3, rightType));
  if (condInFinFilter) {
    pJoin->node.pConditions = reinterpret_cast<SNode*>(pCond);
  } else {
    pJoin->pFullOnCond = reinterpret_cast<SNode*>(pCond);
  }

  if (enableSortWindow) {
    EXPECT_EQ(nodesListMakeAppend(&pJoin->pOnLeft, reinterpret_cast<SNode*>(tjtMakeCol(TJT_LEFT_BLK_ID, 2, leftType))),
              TSDB_CODE_SUCCESS);
    EXPECT_EQ(
        nodesListMakeAppend(&pJoin->pOnRight, reinterpret_cast<SNode*>(tjtMakeCol(TJT_RIGHT_BLK_ID, 2, rightType))),
        TSDB_CODE_SUCCESS);
  }
  return pJoin;
}

std::string tjtFloatRowSignature(SSDataBlock* pBlock, int32_t rowIdx, EJoinType joinType, EJoinSubType subType) {
  int32_t startCol = 0;
  int32_t endCol = 4;
  if (subType == JOIN_STYPE_SEMI) {
    if (joinType == JOIN_TYPE_LEFT) {
      endCol = 2;
    } else if (joinType == JOIN_TYPE_RIGHT) {
      startCol = 2;
    }
  }
  std::string out;
  for (int32_t c = startCol; c < endCol; ++c) {
    if (c > startCol) out += "|";
    auto* pCol = static_cast<SColumnInfoData*>(taosArrayGet(pBlock->pDataBlock, c));
    if (colDataIsNull_s(pCol, rowIdx)) {
      out += "NULL";
    } else if (pCol->info.type == TSDB_DATA_TYPE_INT) {
      out += std::to_string(*reinterpret_cast<const int32_t*>(colDataGetData(pCol, rowIdx)));
    } else if (pCol->info.type == TSDB_DATA_TYPE_FLOAT) {
      float f = *reinterpret_cast<const float*>(colDataGetData(pCol, rowIdx));
      uint32_t bits = 0;
      std::memcpy(&bits, &f, sizeof(bits));
      out += std::to_string(bits);
    } else {
      double d = *reinterpret_cast<const double*>(colDataGetData(pCol, rowIdx));
      uint64_t bits = 0;
      std::memcpy(&bits, &d, sizeof(bits));
      out += std::to_string(bits);
    }
  }
  return out;
}

struct STjtFloatRunResult {
  std::vector<std::string> rows;
  bool                     useSortWindow = false;
  bool                     fallbackToNestedLoop = false;
  bool                     skippedSort[2] = {false, false};
  int64_t                  candidatePairs = 0;
};

STjtFloatRunResult tjtRunFloatJoin(EJoinType joinType, EJoinSubType subType, uint8_t leftType, uint8_t rightType,
                                   const std::vector<std::vector<STjtFloatRow>>& leftBlocks,
                                   const std::vector<std::vector<STjtFloatRow>>& rightBlocks, bool enableSortWindow,
                                   bool condInFinFilter = false) {
  STjtFloatRunResult res;
  SExecTaskInfo*     pTask = tjtCreateTaskInfo("thetaFloatSort");
  SOperatorInfo*     pLeft = tjtCreateFloatSourceOperator(TJT_LEFT_BLK_ID, leftType, leftBlocks, pTask);
  SOperatorInfo*     pRight = tjtCreateFloatSourceOperator(TJT_RIGHT_BLK_ID, rightType, rightBlocks, pTask);
  SOperatorInfo*     downstream[] = {pLeft, pRight};
  SThetaJoinPhysiNode* pJoinNode =
      tjtCreateFloatThetaJoinNode(joinType, subType, leftType, rightType, enableSortWindow, condInFinFilter);

  SOperatorInfo* pJoin = nullptr;
  EXPECT_EQ(createThetaJoinOperatorInfo(downstream, 2, pJoinNode, pTask, &pJoin), TSDB_CODE_SUCCESS);
  if (pJoin != nullptr) {
    while (true) {
      SSDataBlock* pBlock = nullptr;
      int32_t      code = pJoin->fpSet.getNextFn(pJoin, &pBlock);
      EXPECT_EQ(code, TSDB_CODE_SUCCESS);
      if (code != TSDB_CODE_SUCCESS || pBlock == nullptr) break;
      for (int32_t i = 0; i < pBlock->info.rows; ++i) {
        res.rows.push_back(tjtFloatRowSignature(pBlock, i, joinType, subType));
      }
    }
    thetaJoinTestGetStats(pJoin, &res.useSortWindow, &res.fallbackToNestedLoop, &res.candidatePairs, res.skippedSort);
    destroyOperator(pJoin);
  }
  nodesDestroyNode(reinterpret_cast<SNode*>(pJoinNode));
  taosMemoryFree(pTask);
  std::sort(res.rows.begin(), res.rows.end());
  return res;
}

}  // namespace

TEST(thetaJoinTest, floatSortWindowDifferentialAllTypesAndJoins) {
  const std::pair<uint8_t, uint8_t> typePairs[] = {
      {TSDB_DATA_TYPE_FLOAT, TSDB_DATA_TYPE_FLOAT},
      {TSDB_DATA_TYPE_DOUBLE, TSDB_DATA_TYPE_DOUBLE},
      {TSDB_DATA_TYPE_FLOAT, TSDB_DATA_TYPE_DOUBLE},
      {TSDB_DATA_TYPE_DOUBLE, TSDB_DATA_TYPE_FLOAT},
  };
  const std::pair<EJoinType, EJoinSubType> joinKinds[] = {
      {JOIN_TYPE_INNER, JOIN_STYPE_NONE},  {JOIN_TYPE_LEFT, JOIN_STYPE_OUTER},  {JOIN_TYPE_RIGHT, JOIN_STYPE_OUTER},
      {JOIN_TYPE_FULL, JOIN_STYPE_OUTER},  {JOIN_TYPE_LEFT, JOIN_STYPE_SEMI},   {JOIN_TYPE_RIGHT, JOIN_STYPE_SEMI},
      {JOIN_TYPE_LEFT, JOIN_STYPE_ANTI},   {JOIN_TYPE_RIGHT, JOIN_STYPE_ANTI},
  };

  for (const auto& tp : typePairs) {
    const double eps = (tp.first == TSDB_DATA_TYPE_DOUBLE && tp.second == TSDB_DATA_TYPE_DOUBLE)
                           ? static_cast<double>(FLT_COMPAR_TOL_FACTOR * DBL_EPSILON)
                           : static_cast<double>(FLT_COMPAR_TOL_FACTOR * FLT_EPSILON);
    const double base = 1.0;
    const double hiExact = (tp.second == TSDB_DATA_TYPE_FLOAT)
                               ? static_cast<double>(static_cast<float>(base + eps))
                               : (base + eps);
    const double loExact = (tp.second == TSDB_DATA_TYPE_FLOAT)
                               ? static_cast<double>(static_cast<float>(base - eps))
                               : (base - eps);
    const double hiOut = (tp.second == TSDB_DATA_TYPE_FLOAT)
                             ? static_cast<double>(std::nextafterf(static_cast<float>(hiExact), 2.0f))
                             : std::nextafter(hiExact, 2.0);
    const double loOut = (tp.second == TSDB_DATA_TYPE_FLOAT)
                             ? static_cast<double>(std::nextafterf(static_cast<float>(loExact), 0.0f))
                             : std::nextafter(loExact, 0.0);
    // Overlapping windows: center matches both wingLo and wingHi, while wingLo != wingHi.
    const double wingLo = base - 0.75 * eps;
    const double wingHi = base + 0.75 * eps;

    std::vector<std::vector<STjtFloatRow>> leftBlocks = {
        {
            {1, 10, false, 1e20},
            {2, 11, false, -0.0},
            {3, 12, true, 0.0},
            {4, 13, false, base},
            {5, 14, false, -5.25},
        },
        {
            {6, 15, false, +0.0},
            {7, 16, false, base},
            {8, 17, false, wingLo},
            {9, 18, false, wingHi},
            {10, 19, false, 42.5},
        },
    };
    std::vector<std::vector<STjtFloatRow>> rightBlocks = {
        {
            {101, 20, false, hiOut},
            {102, 21, false, +0.0},
            {103, 22, false, wingHi},
            {104, 23, true, 0.0},
            {105, 24, false, loExact},
        },
        {
            {106, 25, false, -0.0},
            {107, 26, false, hiExact},
            {108, 27, false, loOut},
            {109, 28, false, wingLo},
            {110, 29, false, -5.25},
            {111, 30, false, 1e20},
            {112, 31, false, 99.0},
        },
    };

    for (const auto& jk : joinKinds) {
      SCOPED_TRACE(::testing::Message() << "lt=" << static_cast<int>(tp.first) << " rt=" << static_cast<int>(tp.second)
                                        << " jt=" << jk.first << " st=" << jk.second);
      STjtFloatRunResult expected = tjtRunFloatJoin(jk.first, jk.second, tp.first, tp.second, leftBlocks, rightBlocks, false);
      STjtFloatRunResult actual = tjtRunFloatJoin(jk.first, jk.second, tp.first, tp.second, leftBlocks, rightBlocks, true);
      EXPECT_TRUE(actual.useSortWindow);
      EXPECT_FALSE(actual.fallbackToNestedLoop);
      EXPECT_LT(actual.candidatePairs, expected.candidatePairs);
      EXPECT_EQ(actual.rows, expected.rows);
      if (jk.first == JOIN_TYPE_INNER && jk.second == JOIN_STYPE_NONE) {
        auto hasPair = [&](int32_t lid, int32_t rid) {
          const std::string lPrefix = std::to_string(lid) + "|";
          const std::string rToken = "|" + std::to_string(rid) + "|";
          for (const std::string& row : actual.rows) {
            if (row.compare(0, lPrefix.size(), lPrefix) == 0 && row.find(rToken) != std::string::npos) return true;
          }
          return false;
        };
        // Exact boundary rows (24=loExact, 26=hiExact) must match base (13); outside rows (20=hiOut, 27=loOut) must not.
        EXPECT_TRUE(hasPair(13, 24));
        EXPECT_TRUE(hasPair(13, 26));
        EXPECT_FALSE(hasPair(13, 20));
        EXPECT_FALSE(hasPair(13, 27));
        // Overlapping window: base (13) matches both wings (28, 22), while wings do not match each other.
        EXPECT_TRUE(hasPair(13, 28));
        EXPECT_TRUE(hasPair(13, 22));
        EXPECT_FALSE(hasPair(17, 22));
        EXPECT_FALSE(hasPair(18, 28));
      }
    }

    // Implicit INNER JOIN where the float equality lives in node.pConditions (pFinFilter).
    STjtFloatRunResult expWhere =
        tjtRunFloatJoin(JOIN_TYPE_INNER, JOIN_STYPE_NONE, tp.first, tp.second, leftBlocks, rightBlocks, false, true);
    STjtFloatRunResult actWhere =
        tjtRunFloatJoin(JOIN_TYPE_INNER, JOIN_STYPE_NONE, tp.first, tp.second, leftBlocks, rightBlocks, true, true);
    EXPECT_TRUE(actWhere.useSortWindow);
    EXPECT_EQ(actWhere.rows, expWhere.rows);
  }
}

TEST(thetaJoinTest, floatSortWindowEmptyAndAllNull) {
  std::vector<std::vector<STjtFloatRow>> emptyBlocks;
  std::vector<std::vector<STjtFloatRow>> allNullBlocks = {{{1, 1, true, 0.0}, {2, 2, true, 0.0}}};
  std::vector<std::vector<STjtFloatRow>> normalBlocks = {{{3, 3, false, 1.5}, {4, 4, false, 2.5}}};

  const std::pair<std::vector<std::vector<STjtFloatRow>>*, std::vector<std::vector<STjtFloatRow>>*> cases[] = {
      {&emptyBlocks, &normalBlocks},
      {&normalBlocks, &emptyBlocks},
      {&emptyBlocks, &emptyBlocks},
      {&allNullBlocks, &normalBlocks},
      {&normalBlocks, &allNullBlocks},
  };
  const std::pair<EJoinType, EJoinSubType> joinKinds[] = {
      {JOIN_TYPE_INNER, JOIN_STYPE_NONE}, {JOIN_TYPE_LEFT, JOIN_STYPE_OUTER}, {JOIN_TYPE_RIGHT, JOIN_STYPE_OUTER},
      {JOIN_TYPE_FULL, JOIN_STYPE_OUTER}, {JOIN_TYPE_LEFT, JOIN_STYPE_ANTI},  {JOIN_TYPE_RIGHT, JOIN_STYPE_ANTI},
  };
  for (const auto& c : cases) {
    for (const auto& jk : joinKinds) {
      STjtFloatRunResult expected =
          tjtRunFloatJoin(jk.first, jk.second, TSDB_DATA_TYPE_DOUBLE, TSDB_DATA_TYPE_DOUBLE, *c.first, *c.second, false);
      STjtFloatRunResult actual =
          tjtRunFloatJoin(jk.first, jk.second, TSDB_DATA_TYPE_DOUBLE, TSDB_DATA_TYPE_DOUBLE, *c.first, *c.second, true);
      EXPECT_TRUE(actual.useSortWindow);
      EXPECT_EQ(actual.candidatePairs, 0);
      EXPECT_EQ(actual.rows, expected.rows);
    }
  }
}

TEST(thetaJoinTest, floatSortWindowSpecialValuesFallback) {
  const double specials[] = {
      std::numeric_limits<double>::quiet_NaN(),
      std::numeric_limits<double>::infinity(),
      -std::numeric_limits<double>::infinity(),
  };
  for (double special : specials) {
    for (bool onLeft : {true, false}) {
      std::vector<std::vector<STjtFloatRow>> left = {{{1, 1, false, 1.0}, {2, 2, false, onLeft ? special : 2.0}}};
      std::vector<std::vector<STjtFloatRow>> right = {{{3, 3, false, 1.0}, {4, 4, false, onLeft ? 2.0 : special}}};
      for (uint8_t type : {TSDB_DATA_TYPE_FLOAT, TSDB_DATA_TYPE_DOUBLE}) {
        STjtFloatRunResult expected =
            tjtRunFloatJoin(JOIN_TYPE_FULL, JOIN_STYPE_OUTER, type, type, left, right, false);
        STjtFloatRunResult actual = tjtRunFloatJoin(JOIN_TYPE_FULL, JOIN_STYPE_OUTER, type, type, left, right, true);
        EXPECT_FALSE(actual.useSortWindow);
        EXPECT_TRUE(actual.fallbackToNestedLoop);
        EXPECT_EQ(actual.rows, expected.rows);
      }
    }
  }

  // When one side is all-NULL and the opposite side contains NaN/Inf, equality can never match;
  // stay on the 0-candidate fast path instead of falling back to N*M nested-loop comparisons.
  std::vector<std::vector<STjtFloatRow>> allNullSide = {{{1, 1, true, 0.0}, {2, 2, true, 0.0}}};
  std::vector<std::vector<STjtFloatRow>> specialSide = {{
      {3, 3, false, std::numeric_limits<double>::quiet_NaN()},
      {4, 4, false, std::numeric_limits<double>::infinity()},
      {5, 5, false, -std::numeric_limits<double>::infinity()},
      {6, 6, false, 1.0},
  }};
  const std::pair<EJoinType, EJoinSubType> outerAntiKinds[] = {
      {JOIN_TYPE_FULL, JOIN_STYPE_OUTER},
      {JOIN_TYPE_LEFT, JOIN_STYPE_ANTI},
      {JOIN_TYPE_RIGHT, JOIN_STYPE_ANTI},
  };
  for (bool nullOnLeft : {true, false}) {
    const auto& left = nullOnLeft ? allNullSide : specialSide;
    const auto& right = nullOnLeft ? specialSide : allNullSide;
    for (const auto& jk : outerAntiKinds) {
      STjtFloatRunResult expected =
          tjtRunFloatJoin(jk.first, jk.second, TSDB_DATA_TYPE_DOUBLE, TSDB_DATA_TYPE_DOUBLE, left, right, false);
      STjtFloatRunResult actual =
          tjtRunFloatJoin(jk.first, jk.second, TSDB_DATA_TYPE_DOUBLE, TSDB_DATA_TYPE_DOUBLE, left, right, true);
      EXPECT_TRUE(actual.useSortWindow);
      EXPECT_FALSE(actual.fallbackToNestedLoop);
      EXPECT_EQ(actual.candidatePairs, 0);
      EXPECT_EQ(actual.rows, expected.rows);
    }
  }
}

TEST(thetaJoinTest, floatSortWindowPresortedSkipsSort) {
  std::vector<std::vector<STjtFloatRow>> left = {
      {{1, 1, false, -2.0}, {2, 2, false, -0.0}},
      {{3, 3, false, +0.0}, {4, 4, false, 3.5}},
  };
  std::vector<std::vector<STjtFloatRow>> right = {
      {{5, 5, false, -2.0}, {6, 6, false, 0.0}},
      {{7, 7, false, 3.5}, {8, 8, false, 10.0}},
  };
  STjtFloatRunResult expected =
      tjtRunFloatJoin(JOIN_TYPE_INNER, JOIN_STYPE_NONE, TSDB_DATA_TYPE_FLOAT, TSDB_DATA_TYPE_FLOAT, left, right, false);
  STjtFloatRunResult actual =
      tjtRunFloatJoin(JOIN_TYPE_INNER, JOIN_STYPE_NONE, TSDB_DATA_TYPE_FLOAT, TSDB_DATA_TYPE_FLOAT, left, right, true);
  EXPECT_TRUE(actual.useSortWindow);
  EXPECT_TRUE(actual.skippedSort[0]);
  EXPECT_TRUE(actual.skippedSort[1]);
  EXPECT_EQ(actual.rows, expected.rows);
}

TEST(thetaJoinTest, floatSortWindowInvalidPlanAndRuntimeMismatch) {
  SExecTaskInfo* pTask = tjtCreateTaskInfo("thetaInvalidPlan");
  std::vector<std::vector<STjtFloatRow>> rows = {{{1, 1, false, 1.0}}};

  // 1. Only pOnLeft populated -> rejected at operator creation.
  {
    SOperatorInfo*       downstream[] = {
        tjtCreateFloatSourceOperator(TJT_LEFT_BLK_ID, TSDB_DATA_TYPE_FLOAT, rows, pTask),
        tjtCreateFloatSourceOperator(TJT_RIGHT_BLK_ID, TSDB_DATA_TYPE_FLOAT, rows, pTask),
    };
    SThetaJoinPhysiNode* pNode =
        tjtCreateFloatThetaJoinNode(JOIN_TYPE_INNER, JOIN_STYPE_NONE, TSDB_DATA_TYPE_FLOAT, TSDB_DATA_TYPE_FLOAT, false);
    ASSERT_EQ(nodesListMakeAppend(&pNode->pOnLeft, reinterpret_cast<SNode*>(tjtMakeCol(TJT_LEFT_BLK_ID, 2, TSDB_DATA_TYPE_FLOAT))),
              TSDB_CODE_SUCCESS);
    SOperatorInfo* pJoin = nullptr;
    EXPECT_EQ(createThetaJoinOperatorInfo(downstream, 2, pNode, pTask, &pJoin), TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    EXPECT_EQ(pJoin, nullptr);
    nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
  }

  // 2. Non-float key type -> rejected at operator creation.
  {
    SOperatorInfo*       downstream[] = {
        tjtCreateFloatSourceOperator(TJT_LEFT_BLK_ID, TSDB_DATA_TYPE_FLOAT, rows, pTask),
        tjtCreateFloatSourceOperator(TJT_RIGHT_BLK_ID, TSDB_DATA_TYPE_FLOAT, rows, pTask),
    };
    SThetaJoinPhysiNode* pNode =
        tjtCreateFloatThetaJoinNode(JOIN_TYPE_INNER, JOIN_STYPE_NONE, TSDB_DATA_TYPE_FLOAT, TSDB_DATA_TYPE_FLOAT, false);
    ASSERT_EQ(nodesListMakeAppend(&pNode->pOnLeft, reinterpret_cast<SNode*>(tjtMakeCol(TJT_LEFT_BLK_ID, 1, TSDB_DATA_TYPE_INT))),
              TSDB_CODE_SUCCESS);
    ASSERT_EQ(nodesListMakeAppend(&pNode->pOnRight, reinterpret_cast<SNode*>(tjtMakeCol(TJT_RIGHT_BLK_ID, 2, TSDB_DATA_TYPE_FLOAT))),
              TSDB_CODE_SUCCESS);
    SOperatorInfo* pJoin = nullptr;
    EXPECT_EQ(createThetaJoinOperatorInfo(downstream, 2, pNode, pTask, &pJoin), TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    EXPECT_EQ(pJoin, nullptr);
    nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
  }

  // 3. Runtime column type mismatch (plan says FLOAT, block provides DOUBLE) -> rejected on getNext.
  {
    SOperatorInfo*       downstream[] = {
        tjtCreateFloatSourceOperator(TJT_LEFT_BLK_ID, TSDB_DATA_TYPE_DOUBLE, rows, pTask),
        tjtCreateFloatSourceOperator(TJT_RIGHT_BLK_ID, TSDB_DATA_TYPE_FLOAT, rows, pTask),
    };
    SThetaJoinPhysiNode* pNode =
        tjtCreateFloatThetaJoinNode(JOIN_TYPE_INNER, JOIN_STYPE_NONE, TSDB_DATA_TYPE_FLOAT, TSDB_DATA_TYPE_FLOAT, true);
    SOperatorInfo* pJoin = nullptr;
    ASSERT_EQ(createThetaJoinOperatorInfo(downstream, 2, pNode, pTask, &pJoin), TSDB_CODE_SUCCESS);
    SSDataBlock* pRes = nullptr;
    EXPECT_EQ(pJoin->fpSet.getNextFn(pJoin, &pRes), TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR);
    destroyOperator(pJoin);
    nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
  }

  taosMemoryFree(pTask);
}

TEST(thetaJoinTest, floatSortWindowResetAndAllocFailure) {
  SExecTaskInfo*                         pTask = tjtCreateTaskInfo("thetaResetAlloc");
  std::vector<std::vector<STjtFloatRow>> left = {{{1, 1, false, 3.0}, {2, 2, false, 1.0}}, {{3, 3, false, 2.0}}};
  std::vector<std::vector<STjtFloatRow>> right = {{{4, 4, false, 2.0}, {5, 5, false, 4.0}}, {{6, 6, false, 1.0}}};

  SOperatorInfo*       downstream[] = {
      tjtCreateFloatSourceOperator(TJT_LEFT_BLK_ID, TSDB_DATA_TYPE_DOUBLE, left, pTask),
      tjtCreateFloatSourceOperator(TJT_RIGHT_BLK_ID, TSDB_DATA_TYPE_DOUBLE, right, pTask),
  };
  SThetaJoinPhysiNode* pNode =
      tjtCreateFloatThetaJoinNode(JOIN_TYPE_LEFT, JOIN_STYPE_OUTER, TSDB_DATA_TYPE_DOUBLE, TSDB_DATA_TYPE_DOUBLE, true);
  SOperatorInfo* pJoin = nullptr;
  ASSERT_EQ(createThetaJoinOperatorInfo(downstream, 2, pNode, pTask, &pJoin), TSDB_CODE_SUCCESS);

  auto drainOnce = [&]() {
    std::vector<std::string> out;
    while (true) {
      SSDataBlock* pBlock = nullptr;
      EXPECT_EQ(pJoin->fpSet.getNextFn(pJoin, &pBlock), TSDB_CODE_SUCCESS);
      if (pBlock == nullptr) break;
      for (int32_t i = 0; i < pBlock->info.rows; ++i) {
        out.push_back(tjtFloatRowSignature(pBlock, i, JOIN_TYPE_LEFT, JOIN_STYPE_OUTER));
      }
    }
    std::sort(out.begin(), out.end());
    return out;
  };

  std::vector<std::string> run1 = drainOnce();
  ASSERT_EQ(run1.size(), 3u);

  // Reset and re-run should produce identical results.
  ASSERT_EQ(pJoin->fpSet.resetStateFn(pJoin), TSDB_CODE_SUCCESS);
  ASSERT_EQ(downstream[0]->fpSet.resetStateFn(downstream[0]), TSDB_CODE_SUCCESS);
  ASSERT_EQ(downstream[1]->fpSet.resetStateFn(downstream[1]), TSDB_CODE_SUCCESS);
  pJoin->status = OP_NOT_OPENED;
  std::vector<std::string> run2 = drainOnce();
  EXPECT_EQ(run2, run1);

  // Partial allocation failure on side 0 and side 1 must fail cleanly and recover after reset.
  for (int32_t failSide : {0, 1}) {
    ASSERT_EQ(pJoin->fpSet.resetStateFn(pJoin), TSDB_CODE_SUCCESS);
    ASSERT_EQ(downstream[0]->fpSet.resetStateFn(downstream[0]), TSDB_CODE_SUCCESS);
    ASSERT_EQ(downstream[1]->fpSet.resetStateFn(downstream[1]), TSDB_CODE_SUCCESS);
    pJoin->status = OP_NOT_OPENED;
    thetaJoinTestSetAllocFailSide(failSide);
    SSDataBlock* pBlock = nullptr;
    EXPECT_EQ(pJoin->fpSet.getNextFn(pJoin, &pBlock), TSDB_CODE_OUT_OF_MEMORY);
    bool useSort = true;
    thetaJoinTestGetStats(pJoin, &useSort, nullptr, nullptr, nullptr);
    EXPECT_FALSE(useSort);
    thetaJoinTestSetAllocFailSide(-1);
  }

  // Sort failure returned by the sort call itself must propagate through production error handling
  // and never enable the sort window.
  for (int32_t failSide : {0, 1}) {
    ASSERT_EQ(pJoin->fpSet.resetStateFn(pJoin), TSDB_CODE_SUCCESS);
    ASSERT_EQ(downstream[0]->fpSet.resetStateFn(downstream[0]), TSDB_CODE_SUCCESS);
    ASSERT_EQ(downstream[1]->fpSet.resetStateFn(downstream[1]), TSDB_CODE_SUCCESS);
    pJoin->status = OP_NOT_OPENED;
    thetaJoinTestSetSortFailSide(failSide, tjtFailingSortStub);
    SSDataBlock* pBlock = nullptr;
    EXPECT_EQ(pJoin->fpSet.getNextFn(pJoin, &pBlock), TSDB_CODE_OUT_OF_MEMORY);
    bool useSort = true;
    thetaJoinTestGetStats(pJoin, &useSort, nullptr, nullptr, nullptr);
    EXPECT_FALSE(useSort);
    thetaJoinTestSetSortFailSide(-1, nullptr);
  }

  destroyOperator(pJoin);
  nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
  taosMemoryFree(pTask);
}

TEST(thetaJoinTest, floatSortWindowDisjointNoMatchAndCancel) {
  constexpr int32_t                      kRows = 2500;
  std::vector<std::vector<STjtFloatRow>> left(1);
  std::vector<std::vector<STjtFloatRow>> right(1);
  for (int32_t i = 0; i < kRows; ++i) {
    left[0].push_back({i, i, false, static_cast<double>(kRows - i)});
    right[0].push_back({i, i, false, static_cast<double>(100000 + kRows - i)});
  }

  // Disjoint ranges produce 0 candidates and 0 output rows.
  STjtFloatRunResult res =
      tjtRunFloatJoin(JOIN_TYPE_INNER, JOIN_STYPE_NONE, TSDB_DATA_TYPE_DOUBLE, TSDB_DATA_TYPE_DOUBLE, left, right, true);
  EXPECT_TRUE(res.useSortWindow);
  EXPECT_EQ(res.candidatePairs, 0);
  EXPECT_TRUE(res.rows.empty());

  // 1. Task killed during index construction aborts promptly with task error code.
  {
    SExecTaskInfo* pTask = tjtCreateTaskInfo("thetaCancelPrep");
    SOperatorInfo* pLeft = tjtCreateFloatSourceOperator(TJT_LEFT_BLK_ID, TSDB_DATA_TYPE_DOUBLE, left, pTask);
    SOperatorInfo* pRight = tjtCreateFloatSourceOperator(TJT_RIGHT_BLK_ID, TSDB_DATA_TYPE_DOUBLE, right, pTask);
    pRight->fpSet.getNextFn = [](SOperatorInfo* pOp, SSDataBlock** ppRes) -> int32_t {
      int32_t code = tjtSourceNext(pOp, ppRes);
      if (code == TSDB_CODE_SUCCESS && *ppRes == nullptr) {
        pOp->pTaskInfo->code = TSDB_CODE_QRY_TASK_CANCELLED;
      }
      return code;
    };
    SOperatorInfo*       downstream[] = {pLeft, pRight};
    SThetaJoinPhysiNode* pNode =
        tjtCreateFloatThetaJoinNode(JOIN_TYPE_INNER, JOIN_STYPE_NONE, TSDB_DATA_TYPE_DOUBLE, TSDB_DATA_TYPE_DOUBLE, true);
    SOperatorInfo* pJoin = nullptr;
    ASSERT_EQ(createThetaJoinOperatorInfo(downstream, 2, pNode, pTask, &pJoin), TSDB_CODE_SUCCESS);
    SSDataBlock* pOut = nullptr;
    EXPECT_EQ(pJoin->fpSet.getNextFn(pJoin, &pOut), TSDB_CODE_QRY_TASK_CANCELLED);
    EXPECT_EQ(pOut, nullptr);
    destroyOperator(pJoin);
    nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
    taosMemoryFree(pTask);
  }

  // 2. Task killed after sort completes, mid-way through disjoint no-match window scan in thetaBuildSortBatch.
  {
    SExecTaskInfo*       pTask = tjtCreateTaskInfo("thetaCancelScan");
    SOperatorInfo*       downstream[] = {
        tjtCreateFloatSourceOperator(TJT_LEFT_BLK_ID, TSDB_DATA_TYPE_DOUBLE, left, pTask),
        tjtCreateFloatSourceOperator(TJT_RIGHT_BLK_ID, TSDB_DATA_TYPE_DOUBLE, right, pTask),
    };
    SThetaJoinPhysiNode* pNode =
        tjtCreateFloatThetaJoinNode(JOIN_TYPE_INNER, JOIN_STYPE_NONE, TSDB_DATA_TYPE_DOUBLE, TSDB_DATA_TYPE_DOUBLE, true);
    SOperatorInfo* pJoin = nullptr;
    ASSERT_EQ(createThetaJoinOperatorInfo(downstream, 2, pNode, pTask, &pJoin), TSDB_CODE_SUCCESS);
    thetaJoinTestSetCancelAfterScanWork(1024);
    SSDataBlock* pOut = nullptr;
    EXPECT_EQ(pJoin->fpSet.getNextFn(pJoin, &pOut), TSDB_CODE_QRY_TASK_CANCELLED);
    thetaJoinTestSetCancelAfterScanWork(-1);
    EXPECT_EQ(pOut, nullptr);
    bool    useSort = false;
    int64_t pairs = -1;
    thetaJoinTestGetStats(pJoin, &useSort, nullptr, &pairs, nullptr);
    EXPECT_TRUE(useSort);
    EXPECT_EQ(pairs, 0);
    destroyOperator(pJoin);
    nodesDestroyNode(reinterpret_cast<SNode*>(pNode));
    taosMemoryFree(pTask);
  }
}

TEST(thetaJoinTest, floatSortWindowSparseCandidateReduction) {
  constexpr int32_t                      kRows = 1000;
  std::vector<std::vector<STjtFloatRow>> left(1);
  std::vector<std::vector<STjtFloatRow>> right(1);
  for (int32_t i = 0; i < kRows; ++i) {
    int32_t shuffledL = (i * 73) % kRows;
    int32_t shuffledR = (i * 137) % kRows;
    left[0].push_back({i, shuffledL, false, static_cast<double>(shuffledL) * 1.0});
    right[0].push_back({i, shuffledR, false, static_cast<double>(shuffledR) * 1.0});
  }

  STjtFloatRunResult actual =
      tjtRunFloatJoin(JOIN_TYPE_INNER, JOIN_STYPE_NONE, TSDB_DATA_TYPE_DOUBLE, TSDB_DATA_TYPE_DOUBLE, left, right, true);
  EXPECT_TRUE(actual.useSortWindow);
  EXPECT_FALSE(actual.fallbackToNestedLoop);
  EXPECT_EQ(actual.candidatePairs, kRows);
  EXPECT_EQ(static_cast<int32_t>(actual.rows.size()), kRows);
}


TEST(thetaJoinTest, innerCrossJoinBatchesFixedWidthOutputRows) {
  std::vector<std::vector<STjtRow>> left = {
      {{1000, 1, 11}, {1001, 2, 22}, {1002, 3, 33}},
  };
  std::vector<std::vector<STjtRow>> right = {
      {{2000, 4, 44}, {2001, 5, 55}},
  };
  TjtCrossResult actual = tjtRunThetaCrossJoin(left, right, "thetaCrossBatchFast");
  ASSERT_EQ(1u, actual.blockRows.size());
  EXPECT_EQ(6, actual.blockRows[0]);
  std::vector<std::string> expected = {
      "1000|1|11|2000|4|44", "1000|1|11|2001|5|55",
      "1001|2|22|2000|4|44", "1001|2|22|2001|5|55",
      "1002|3|33|2000|4|44", "1002|3|33|2001|5|55",
  };
  std::sort(expected.begin(), expected.end());
  EXPECT_EQ(expected, actual.rows);
}

TEST(thetaJoinTest, innerCrossJoinFallsBackForNullableColumnAndKeepsNulls) {
  std::vector<std::vector<STjtRow>> left = {
      {{1000, 1, 11}, {1001, 2, 22}},
  };
  std::vector<std::vector<STjtRow>> right = {
      {{2000, 4, 44}, {2001, 5, 55}},
  };
  // A NULL in the right key column clears thetaColAllNonNull and must disable the raw-copy
  // fast path while preserving the NULL in the joined output.
  TjtCrossResult actual = tjtRunThetaCrossJoin(left, right, "thetaCrossBatchNull", 0, 1, TJT_KEY_SLOT);
  ASSERT_EQ(1u, actual.blockRows.size());
  EXPECT_EQ(4, actual.blockRows[0]);
  std::vector<std::string> expected = {
      "1000|1|11|2000|4|44", "1000|1|11|2001|NULL|55",
      "1001|2|22|2000|4|44", "1001|2|22|2001|NULL|55",
  };
  std::sort(expected.begin(), expected.end());
  EXPECT_EQ(expected, actual.rows);
}

TEST(thetaJoinTest, innerCrossJoinBatchesAcrossManySmallBlocks) {
  std::vector<std::vector<STjtRow>> left;
  std::vector<std::vector<STjtRow>> right;
  std::vector<std::string> expected;
  for (int32_t i = 0; i < 8; ++i) {
    left.push_back({{1000 + i, i, 10 + i}, {2000 + i, i, 20 + i}});
    right.push_back({{3000 + i, 100 + i, 30 + i}});
  }
  for (int32_t i = 0; i < 8; ++i) {
    for (int32_t li = 0; li < 2; ++li) {
      int64_t lts = li == 0 ? 1000 + i : 2000 + i;
      int32_t lval = li == 0 ? 10 + i : 20 + i;
      for (int32_t ri = 0; ri < 8; ++ri) {
        int64_t rts = 3000 + ri;
        int32_t rval = 30 + ri;
        expected.push_back(std::to_string(lts) + "|" + std::to_string(i) + "|" + std::to_string(lval) + "|" +
                           std::to_string(rts) + "|" + std::to_string(100 + ri) + "|" + std::to_string(rval));
      }
    }
  }
  TjtCrossResult actual = tjtRunThetaCrossJoin(left, right, "thetaCrossManyBlocks");
  ASSERT_EQ(1u, actual.blockRows.size());
  EXPECT_EQ(128, actual.blockRows[0]);
  std::sort(expected.begin(), expected.end());
  EXPECT_EQ(expected, actual.rows);
}

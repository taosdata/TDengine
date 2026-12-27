/*
 * Copyright (c) 2019 TAOS Data, Inc.
 */

#include <math.h>
#include <stdint.h>
#include <stdlib.h>

#include "executorInt.h"
#include "filter.h"
#include "operator.h"
#include "querytask.h"
#include "talgo.h"
#include "tcompare.h"
#include "tdatablock.h"

#define THETA_JOIN_BLOCK_ROWS   1
#define THETA_CANCEL_CHECK_MASK 1023

typedef struct SThetaFloatKey {
  union {
    float  f;
    double d;
  } val;
  int32_t blockIdx;
  int32_t rowIdx;
  int32_t flatRow;
} SThetaFloatKey;

typedef struct SThetaJoinInfo {
  EJoinType       joinType;
  EJoinSubType    subType;
  SNodeList*      pTargets;
  SFilterInfo*    pOnFilter;
  SFilterInfo*    pFinFilter;
  SArray*         pBlocks[2];
  SSDataBlock*    pCandidates;
  int32_t         leftBlock;
  int32_t         rightBlock;
  int32_t         leftRow;
  int32_t         rightRow;
  int64_t         inputBlockId[2];
  bool*           matched[2];
  int32_t         totalRows[2];
  int32_t         lastRow[2];
  int32_t         emitSide;
  int32_t         emitRow;
  bool            loaded;
  bool            done;
  int32_t         emitBlock;
  int32_t         emitBlockRow;
  bool            hasFloatSortKeys;
  int32_t         sortKeySlot[2];
  uint8_t         sortKeyType[2];
  __compar_fn_t   sortKeyCmp;
  SThetaFloatKey* sortIndex[2];
  int32_t         sortCount[2];
  int32_t         sortLeftIdx;
  int32_t         sortWinLo;
  int32_t         sortWinHi;
  int32_t         sortWinCur;
  bool            sortWinReady;
  bool            useSortWindow;
  bool            fallbackToNestedLoop;
  bool            skippedSort[2];
  int64_t         candidatePairs;
} SThetaJoinInfo;

#if defined(BUILD_TEST)
typedef int32_t (*FThetaSortFn)(void* base, int64_t num, int64_t size, const void* param, __ext_compar_fn_t cmp);
static threadlocal int32_t      g_thetaTestAllocFailSide = -1;
static threadlocal int32_t      g_thetaTestSortFailSide = -1;
static threadlocal FThetaSortFn g_thetaTestSortFn = NULL;
static threadlocal int32_t      g_thetaTestCancelAfterScanWork = -1;

void thetaJoinTestSetAllocFailSide(int32_t failSide) { g_thetaTestAllocFailSide = failSide; }
void thetaJoinTestSetSortFailSide(int32_t failSide, FThetaSortFn sortFn) {
  g_thetaTestSortFailSide = failSide;
  g_thetaTestSortFn = sortFn;
}
void thetaJoinTestSetCancelAfterScanWork(int32_t workSteps) { g_thetaTestCancelAfterScanWork = workSteps; }

void thetaJoinTestGetStats(const SOperatorInfo* pOperator, bool* pUseSortWindow, bool* pFallbackToNestedLoop,
                           int64_t* pCandidatePairs, bool skippedSort[2]) {
  if (NULL == pOperator || NULL == pOperator->info) return;
  const SThetaJoinInfo* pInfo = (const SThetaJoinInfo*)pOperator->info;
  if (pUseSortWindow) *pUseSortWindow = pInfo->useSortWindow;
  if (pFallbackToNestedLoop) *pFallbackToNestedLoop = pInfo->fallbackToNestedLoop;
  if (pCandidatePairs) *pCandidatePairs = pInfo->candidatePairs;
  if (skippedSort) {
    skippedSort[0] = pInfo->skippedSort[0];
    skippedSort[1] = pInfo->skippedSort[1];
  }
}
#endif

static int32_t thetaSortIndexEntries(void* base, int64_t num, int64_t size, __ext_compar_fn_t cmp, int32_t side) {
#if defined(BUILD_TEST)
  if (g_thetaTestSortFailSide == side && NULL != g_thetaTestSortFn) {
    return g_thetaTestSortFn(base, num, size, NULL, cmp);
  }
#else
  (void)side;
#endif
  return taosqsort(base, num, size, NULL, cmp);
}

static bool thetaIsFloatKeyType(uint8_t type) {
  return TSDB_DATA_TYPE_FLOAT == type || TSDB_DATA_TYPE_DOUBLE == type;
}

static __compar_fn_t thetaBindFloatComparator(uint8_t leftType, uint8_t rightType) {
  if (TSDB_DATA_TYPE_FLOAT == leftType && TSDB_DATA_TYPE_FLOAT == rightType) {
    return compareFloatVal;
  }
  if (TSDB_DATA_TYPE_DOUBLE == leftType && TSDB_DATA_TYPE_DOUBLE == rightType) {
    return compareDoubleVal;
  }
  if (TSDB_DATA_TYPE_FLOAT == leftType && TSDB_DATA_TYPE_DOUBLE == rightType) {
    return compareFloatDouble;
  }
  if (TSDB_DATA_TYPE_DOUBLE == leftType && TSDB_DATA_TYPE_FLOAT == rightType) {
    return compareDoubleFloat;
  }
  return NULL;
}

static int32_t thetaValidateSortKeyConfig(const SThetaJoinPhysiNode* pJoinNode, SThetaJoinInfo* pInfo) {
  int32_t leftLen = LIST_LENGTH(pJoinNode->pOnLeft);
  int32_t rightLen = LIST_LENGTH(pJoinNode->pOnRight);
  if (0 == leftLen && 0 == rightLen) {
    return TSDB_CODE_SUCCESS;
  }
  if (1 != leftLen || 1 != rightLen) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  SNode* pLeftNode = nodesListGetNode(pJoinNode->pOnLeft, 0);
  SNode* pRightNode = nodesListGetNode(pJoinNode->pOnRight, 0);
  if (NULL == pLeftNode || NULL == pRightNode || QUERY_NODE_COLUMN != nodeType(pLeftNode) ||
      QUERY_NODE_COLUMN != nodeType(pRightNode)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  const SColumnNode* pLeftCol = (const SColumnNode*)pLeftNode;
  const SColumnNode* pRightCol = (const SColumnNode*)pRightNode;
  if (pLeftCol->dataBlockId != pInfo->inputBlockId[0] || pRightCol->dataBlockId != pInfo->inputBlockId[1] ||
      pLeftCol->slotId < 0 || pRightCol->slotId < 0 || !thetaIsFloatKeyType(pLeftCol->node.resType.type) ||
      !thetaIsFloatKeyType(pRightCol->node.resType.type)) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  pInfo->sortKeySlot[0] = pLeftCol->slotId;
  pInfo->sortKeySlot[1] = pRightCol->slotId;
  pInfo->sortKeyType[0] = pLeftCol->node.resType.type;
  pInfo->sortKeyType[1] = pRightCol->node.resType.type;
  pInfo->sortKeyCmp = thetaBindFloatComparator(pInfo->sortKeyType[0], pInfo->sortKeyType[1]);
  if (NULL == pInfo->sortKeyCmp) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  pInfo->hasFloatSortKeys = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t thetaCmpFloatIndexEntry(const void* pA, const void* pB, const void* param) {
  (void)param;
  const SThetaFloatKey* a = (const SThetaFloatKey*)pA;
  const SThetaFloatKey* b = (const SThetaFloatKey*)pB;
  if (a->val.f < b->val.f) return -1;
  if (a->val.f > b->val.f) return 1;
  return a->flatRow < b->flatRow ? -1 : (a->flatRow > b->flatRow ? 1 : 0);
}

static int32_t thetaCmpDoubleIndexEntry(const void* pA, const void* pB, const void* param) {
  (void)param;
  const SThetaFloatKey* a = (const SThetaFloatKey*)pA;
  const SThetaFloatKey* b = (const SThetaFloatKey*)pB;
  if (a->val.d < b->val.d) return -1;
  if (a->val.d > b->val.d) return 1;
  return a->flatRow < b->flatRow ? -1 : (a->flatRow > b->flatRow ? 1 : 0);
}

static void thetaFreeSortIndices(SThetaJoinInfo* pInfo) {
  for (int32_t side = 0; side < 2; ++side) {
    taosMemoryFreeClear(pInfo->sortIndex[side]);
    pInfo->sortCount[side] = 0;
  }
}

static int32_t thetaPrepareSortWindow(SThetaJoinInfo* pInfo, SExecTaskInfo* pTaskInfo) {
  if (!pInfo->hasFloatSortKeys) {
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t side = 0; side < 2; ++side) {
    int32_t numBlocks = taosArrayGetSize(pInfo->pBlocks[side]);
    for (int32_t b = 0; b < numBlocks; ++b) {
      SSDataBlock* pBlock = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[side], b);
      if (NULL == pBlock || 0 == pBlock->info.rows) continue;
      if (pInfo->sortKeySlot[side] < 0 || pInfo->sortKeySlot[side] >= taosArrayGetSize(pBlock->pDataBlock)) {
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, pInfo->sortKeySlot[side]);
      if (NULL == pCol || pCol->info.type != pInfo->sortKeyType[side]) {
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
    }
  }

  if (0 == pInfo->totalRows[0] || 0 == pInfo->totalRows[1]) {
    pInfo->useSortWindow = true;
    return TSDB_CODE_SUCCESS;
  }

  bool    isSorted[2] = {true, true};
  bool    foundNonFinite = false;
  int32_t nonFiniteSide = -1;
  int32_t nonFiniteRow = -1;
  bool    hasNonNull[2] = {false, false};
  for (int32_t side = 0; side < 2; ++side) {
    if (!foundNonFinite) {
      if ((size_t)pInfo->totalRows[side] > SIZE_MAX / sizeof(SThetaFloatKey)) {
        thetaFreeSortIndices(pInfo);
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
#if defined(BUILD_TEST)
      if (g_thetaTestAllocFailSide == side) {
        thetaFreeSortIndices(pInfo);
        return TSDB_CODE_OUT_OF_MEMORY;
      }
#endif
      pInfo->sortIndex[side] = taosMemoryMalloc((size_t)pInfo->totalRows[side] * sizeof(SThetaFloatKey));
      if (NULL == pInfo->sortIndex[side]) {
        int32_t code = terrno ? terrno : TSDB_CODE_OUT_OF_MEMORY;
        thetaFreeSortIndices(pInfo);
        return code;
      }
    }

    int32_t numBlocks = taosArrayGetSize(pInfo->pBlocks[side]);
    int32_t flatRow = 0;
    int32_t count = 0;
    bool    isFloat = (TSDB_DATA_TYPE_FLOAT == pInfo->sortKeyType[side]);
    for (int32_t b = 0; b < numBlocks; ++b) {
      SSDataBlock*     pBlock = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[side], b);
      SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, pInfo->sortKeySlot[side]);
      for (int32_t r = 0; r < pBlock->info.rows; ++r, ++flatRow) {
        if ((flatRow & THETA_CANCEL_CHECK_MASK) == 0 && isTaskKilled(pTaskInfo)) {
          thetaFreeSortIndices(pInfo);
          return pTaskInfo->code;
        }
        if (colDataIsNull_s(pCol, r)) continue;
        hasNonNull[side] = true;
        if (foundNonFinite) {
          // Only needed to confirm whether this side has any non-NULL key.
          break;
        }
        SThetaFloatKey entry = {0};
        entry.blockIdx = b;
        entry.rowIdx = r;
        entry.flatRow = flatRow;
        if (isFloat) {
          float v = *(const float*)colDataGetData(pCol, r);
          if (!isfinite(v)) {
            thetaFreeSortIndices(pInfo);
            foundNonFinite = true;
            nonFiniteSide = side;
            nonFiniteRow = flatRow;
            break;
          }
          entry.val.f = v;
          if (count > 0 && pInfo->sortIndex[side][count - 1].val.f > v) {
            isSorted[side] = false;
          }
        } else {
          double v = *(const double*)colDataGetData(pCol, r);
          if (!isfinite(v)) {
            thetaFreeSortIndices(pInfo);
            foundNonFinite = true;
            nonFiniteSide = side;
            nonFiniteRow = flatRow;
            break;
          }
          entry.val.d = v;
          if (count > 0 && pInfo->sortIndex[side][count - 1].val.d > v) {
            isSorted[side] = false;
          }
        }
        pInfo->sortIndex[side][count++] = entry;
      }
      if (foundNonFinite && hasNonNull[side]) break;
    }
    if (!foundNonFinite) {
      pInfo->sortCount[side] = count;
    }
    // If either side has no non-NULL join keys, equality cannot match any pair even if
    // the opposite side contains NaN/Inf.
    if (!hasNonNull[side]) {
      thetaFreeSortIndices(pInfo);
      pInfo->useSortWindow = true;
      pInfo->done = true;
      return TSDB_CODE_SUCCESS;
    }
  }

  if (foundNonFinite) {
    thetaFreeSortIndices(pInfo);
    pInfo->useSortWindow = false;
    pInfo->fallbackToNestedLoop = true;
    qDebug("theta join fallback to nested loop on non-finite key (side=%d, row=%d)", nonFiniteSide, nonFiniteRow);
    return TSDB_CODE_SUCCESS;
  }

  for (int32_t side = 0; side < 2; ++side) {
    if (isTaskKilled(pTaskInfo)) {
      thetaFreeSortIndices(pInfo);
      return pTaskInfo->code;
    }
    pInfo->skippedSort[side] = isSorted[side];
    if (!isSorted[side]) {
      int32_t code = thetaSortIndexEntries(
          pInfo->sortIndex[side], pInfo->sortCount[side], (int64_t)sizeof(SThetaFloatKey),
          TSDB_DATA_TYPE_FLOAT == pInfo->sortKeyType[side] ? thetaCmpFloatIndexEntry : thetaCmpDoubleIndexEntry, side);
      if (TSDB_CODE_SUCCESS != code) {
        thetaFreeSortIndices(pInfo);
        return code;
      }
    }
  }
  pInfo->useSortWindow = true;
  return TSDB_CODE_SUCCESS;
}

static int32_t thetaFlatRow(SThetaJoinInfo* pInfo, int32_t side, int32_t blockIdx, int32_t rowIdx) {
  int32_t flatRow = rowIdx;
  for (int32_t i = 0; i < blockIdx; ++i) {
    SSDataBlock* pBlock = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[side], i);
    flatRow += pBlock->info.rows;
  }
  return flatRow;
}

// Match the executor's downstream validation and explain accounting contract.
static int32_t thetaGetNextDownstreamBlock(SOperatorInfo* pOperator, int32_t side, SSDataBlock** ppBlock) {
  *ppBlock = NULL;
  if (isTaskKilled(pOperator->pTaskInfo)) {
    return pOperator->pTaskInfo->code;
  }
  recordOpExecBeforeDownstream(pOperator);
  int32_t code = getNextBlockFromDownstreamImpl(pOperator, side, true, ppBlock);
  if (TSDB_CODE_SUCCESS == code) {
    code = blockDataCheck(*ppBlock);
  }
  recordOpExecAfterDownstream(pOperator, *ppBlock != NULL && code == TSDB_CODE_SUCCESS ? (*ppBlock)->info.rows : 0);
  return code;
}

static int32_t thetaLoadInput(SOperatorInfo* pOperator, SThetaJoinInfo* pInfo, int32_t side) {
  pInfo->pBlocks[side] = taosArrayInit(4, sizeof(SSDataBlock*));
  if (NULL == pInfo->pBlocks[side]) return terrno;
  while (true) {
    SSDataBlock* pBlock = NULL;
    int32_t code = thetaGetNextDownstreamBlock(pOperator, side, &pBlock);
    if (code) return code;
    if (NULL == pBlock) break;
    if (0 == pBlock->info.rows) continue;
    SSDataBlock* pCopy = NULL;
    code = createOneDataBlock(pBlock, true, &pCopy);
    if (code) return code;
    if (NULL == taosArrayPush(pInfo->pBlocks[side], &pCopy)) {
      blockDataDestroy(pCopy);
      return terrno;
    }
  }
  return TSDB_CODE_SUCCESS;
}

static int32_t thetaAppendPair(SThetaJoinInfo* pInfo, SSDataBlock* pLeft, int32_t leftRow,
                               SSDataBlock* pRight, int32_t rightRow) {
  int32_t dstRow = pInfo->pCandidates->info.rows;
  SNode* pNode = NULL;
  FOREACH(pNode, pInfo->pTargets) {
    STargetNode* pTarget = (STargetNode*)pNode;
    if (QUERY_NODE_COLUMN != nodeType(pTarget->pExpr)) continue;
    SColumnNode* pCol = (SColumnNode*)pTarget->pExpr;
    bool leftSide = pCol->dataBlockId == pInfo->inputBlockId[0];
    SSDataBlock* pSrc = leftSide ? pLeft : pRight;
    int32_t srcRow = pSrc == pLeft ? leftRow : rightRow;
    SColumnInfoData* pSrcCol = taosArrayGet(pSrc->pDataBlock, pCol->slotId);
    SColumnInfoData* pDstCol = taosArrayGet(pInfo->pCandidates->pDataBlock, pTarget->slotId);
    if (NULL == pSrcCol || NULL == pDstCol) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    bool isNull = colDataIsNull_s(pSrcCol, srcRow);
    int32_t code = colDataSetVal(pDstCol, dstRow, isNull ? NULL : colDataGetData(pSrcCol, srcRow), isNull);
    if (code) return code;
  }
  pInfo->pCandidates->info.rows++;
  return TSDB_CODE_SUCCESS;
}

static int32_t thetaAppendUnmatchedAt(SThetaJoinInfo* pInfo, int32_t side, SSDataBlock* pSrcBlock, int32_t srcRow) {
  blockDataCleanup(pInfo->pCandidates);
  if (NULL == pSrcBlock) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;

  SNode* pNode = NULL;
  FOREACH(pNode, pInfo->pTargets) {
    STargetNode* pTarget = (STargetNode*)pNode;
    if (QUERY_NODE_COLUMN != nodeType(pTarget->pExpr)) continue;
    SColumnNode* pCol = (SColumnNode*)pTarget->pExpr;
    bool targetOnSide = pCol->dataBlockId == pInfo->inputBlockId[side];
    SColumnInfoData* pDstCol = taosArrayGet(pInfo->pCandidates->pDataBlock, pTarget->slotId);
    if (NULL == pDstCol) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    if (!targetOnSide) {
      int32_t code = colDataSetVal(pDstCol, 0, NULL, true);
      if (code) return code;
      continue;
    }
    SColumnInfoData* pSrcCol = taosArrayGet(pSrcBlock->pDataBlock, pCol->slotId);
    if (NULL == pSrcCol) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    bool isNull = colDataIsNull_s(pSrcCol, srcRow);
    int32_t code = colDataSetVal(pDstCol, 0, isNull ? NULL : colDataGetData(pSrcCol, srcRow), isNull);
    if (code) return code;
  }
  pInfo->pCandidates->info.rows = 1;
  return TSDB_CODE_SUCCESS;
}

static int32_t thetaBuildSortBatch(SThetaJoinInfo* pInfo, SExecTaskInfo* pTaskInfo) {
  blockDataCleanup(pInfo->pCandidates);
  uint32_t work = 0;
  while (pInfo->sortLeftIdx < pInfo->sortCount[0] && pInfo->pCandidates->info.rows < THETA_JOIN_BLOCK_ROWS) {
#if defined(BUILD_TEST)
    if (g_thetaTestCancelAfterScanWork > 0 && (int32_t)work + 1 >= g_thetaTestCancelAfterScanWork) {
      pTaskInfo->code = TSDB_CODE_QRY_TASK_CANCELLED;
    }
#endif
    if ((++work & THETA_CANCEL_CHECK_MASK) == 0 && isTaskKilled(pTaskInfo)) {
      return pTaskInfo->code;
    }
    const SThetaFloatKey* pLeftKey = &pInfo->sortIndex[0][pInfo->sortLeftIdx];
    if (!pInfo->sortWinReady) {
      const void* pLeftPtr = (TSDB_DATA_TYPE_FLOAT == pInfo->sortKeyType[0]) ? (const void*)&pLeftKey->val.f
                                                                              : (const void*)&pLeftKey->val.d;
      while (pInfo->sortWinLo < pInfo->sortCount[1]) {
        if ((++work & THETA_CANCEL_CHECK_MASK) == 0 && isTaskKilled(pTaskInfo)) {
          return pTaskInfo->code;
        }
        const SThetaFloatKey* pRightKey = &pInfo->sortIndex[1][pInfo->sortWinLo];
        const void*           pRightPtr = (TSDB_DATA_TYPE_FLOAT == pInfo->sortKeyType[1])
                                              ? (const void*)&pRightKey->val.f
                                              : (const void*)&pRightKey->val.d;
        if (pInfo->sortKeyCmp(pLeftPtr, pRightPtr) > 0) {
          pInfo->sortWinLo++;
        } else {
          break;
        }
      }
      if (pInfo->sortWinHi < pInfo->sortWinLo) {
        pInfo->sortWinHi = pInfo->sortWinLo;
      }
      while (pInfo->sortWinHi < pInfo->sortCount[1]) {
        if ((++work & THETA_CANCEL_CHECK_MASK) == 0 && isTaskKilled(pTaskInfo)) {
          return pTaskInfo->code;
        }
        const SThetaFloatKey* pRightKey = &pInfo->sortIndex[1][pInfo->sortWinHi];
        const void*           pRightPtr = (TSDB_DATA_TYPE_FLOAT == pInfo->sortKeyType[1])
                                              ? (const void*)&pRightKey->val.f
                                              : (const void*)&pRightKey->val.d;
        if (pInfo->sortKeyCmp(pLeftPtr, pRightPtr) >= 0) {
          pInfo->sortWinHi++;
        } else {
          break;
        }
      }
      pInfo->sortWinCur = pInfo->sortWinLo;
      pInfo->sortWinReady = true;
    }

    if (pInfo->sortWinCur >= pInfo->sortWinHi) {
      pInfo->sortLeftIdx++;
      pInfo->sortWinReady = false;
      continue;
    }

    const SThetaFloatKey* pRightKey = &pInfo->sortIndex[1][pInfo->sortWinCur++];
    SSDataBlock*          pLeftBlock = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[0], pLeftKey->blockIdx);
    SSDataBlock*          pRightBlock = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[1], pRightKey->blockIdx);
    pInfo->lastRow[0] = pLeftKey->flatRow;
    pInfo->lastRow[1] = pRightKey->flatRow;
    pInfo->candidatePairs++;
    int32_t code = thetaAppendPair(pInfo, pLeftBlock, pLeftKey->rowIdx, pRightBlock, pRightKey->rowIdx);
    if (code) return code;
    if (pInfo->sortWinCur >= pInfo->sortWinHi) {
      pInfo->sortLeftIdx++;
      pInfo->sortWinReady = false;
    }
  }
  pInfo->done = pInfo->sortLeftIdx >= pInfo->sortCount[0];
  return TSDB_CODE_SUCCESS;
}

static int32_t thetaBuildBatch(SThetaJoinInfo* pInfo) {
  blockDataCleanup(pInfo->pCandidates);
  int32_t leftBlocks = taosArrayGetSize(pInfo->pBlocks[0]);
  int32_t rightBlocks = taosArrayGetSize(pInfo->pBlocks[1]);
  while (pInfo->leftBlock < leftBlocks && pInfo->pCandidates->info.rows < THETA_JOIN_BLOCK_ROWS) {
    SSDataBlock* pLeft = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[0], pInfo->leftBlock);
    if (pInfo->leftRow >= pLeft->info.rows) {
      pInfo->leftRow = 0;
      pInfo->leftBlock++;
      continue;
    }

    SSDataBlock* pRight = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[1], pInfo->rightBlock);
    pInfo->lastRow[0] = thetaFlatRow(pInfo, 0, pInfo->leftBlock, pInfo->leftRow);
    pInfo->lastRow[1] = thetaFlatRow(pInfo, 1, pInfo->rightBlock, pInfo->rightRow);
    pInfo->candidatePairs++;
    int32_t code = thetaAppendPair(pInfo, pLeft, pInfo->leftRow, pRight, pInfo->rightRow++);
    if (code) return code;

    if (pInfo->rightRow >= pRight->info.rows) {
      pInfo->rightRow = 0;
      pInfo->rightBlock++;
      if (pInfo->rightBlock >= rightBlocks) {
        pInfo->rightBlock = 0;
        pInfo->leftRow++;
      }
    }
    if (pInfo->leftRow >= pLeft->info.rows) {
      pInfo->leftRow = 0;
      pInfo->leftBlock++;
    }
  }
  pInfo->done = pInfo->leftBlock >= leftBlocks;
  return TSDB_CODE_SUCCESS;
}

static int32_t thetaJoinNext(SOperatorInfo* pOperator, SSDataBlock** ppResult) {
  SThetaJoinInfo* pInfo = pOperator->info;
  *ppResult = NULL;
  if (isTaskKilled(pOperator->pTaskInfo)) return pOperator->pTaskInfo->code;
  if (!pInfo->loaded) {
    int32_t code = thetaLoadInput(pOperator, pInfo, 0);
    if (code) return code;
    code = thetaLoadInput(pOperator, pInfo, 1);
    if (code) return code;
    for (int32_t side = 0; side < 2; ++side) {
      for (int32_t i = 0; i < taosArrayGetSize(pInfo->pBlocks[side]); ++i) {
        int32_t rows = (*(SSDataBlock**)taosArrayGet(pInfo->pBlocks[side], i))->info.rows;
        if (rows > INT32_MAX - pInfo->totalRows[side]) return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        pInfo->totalRows[side] += rows;
      }
      pInfo->matched[side] = taosMemoryCalloc(pInfo->totalRows[side], sizeof(bool));
      if (pInfo->totalRows[side] > 0 && NULL == pInfo->matched[side]) return terrno;
    }
    code = thetaPrepareSortWindow(pInfo, pOperator->pTaskInfo);
    if (code) return code;
    pInfo->loaded = true;
    if (0 == pInfo->totalRows[0] || 0 == pInfo->totalRows[1]) pInfo->done = true;
  }
  while (!pInfo->done) {
    if (isTaskKilled(pOperator->pTaskInfo)) return pOperator->pTaskInfo->code;
    int32_t code = pInfo->useSortWindow ? thetaBuildSortBatch(pInfo, pOperator->pTaskInfo) : thetaBuildBatch(pInfo);
    if (code) return code;
    if (pInfo->pCandidates->info.rows > 0 && pInfo->pOnFilter) {
      code = doFilter(pInfo->pCandidates, pInfo->pOnFilter, NULL, NULL);
      if (code) return code;
    }
    if (pInfo->pCandidates->info.rows > 0) {
      for (int32_t side = 0; side < 2; ++side) {
        if (pInfo->lastRow[side] < 0 || pInfo->lastRow[side] >= pInfo->totalRows[side]) {
          return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        }
      }
      bool leftAlreadyMatched = pInfo->matched[0][pInfo->lastRow[0]];
      bool rightAlreadyMatched = pInfo->matched[1][pInfo->lastRow[1]];

      // A row is matched as soon as it satisfies the JOIN ... ON predicate.
      // The final filter is a post-join filter and must not turn an actual
      // match into an unmatched outer-join row.
      pInfo->matched[0][pInfo->lastRow[0]] = true;
      pInfo->matched[1][pInfo->lastRow[1]] = true;
      if (pInfo->pFinFilter) {
        code = doFilter(pInfo->pCandidates, pInfo->pFinFilter, NULL, NULL);
        if (code) return code;
      }
      if (pInfo->pCandidates->info.rows > 0) {
        if ((JOIN_STYPE_SEMI == pInfo->subType &&
             ((JOIN_TYPE_LEFT == pInfo->joinType && leftAlreadyMatched) ||
              (JOIN_TYPE_RIGHT == pInfo->joinType && rightAlreadyMatched))) ||
            JOIN_STYPE_ANTI == pInfo->subType) {
          blockDataCleanup(pInfo->pCandidates);
          continue;
        }
        *ppResult = pInfo->pCandidates;
        return TSDB_CODE_SUCCESS;
      }
    }
  }

  int32_t side = -1;
  if (JOIN_STYPE_ANTI == pInfo->subType) {
    side = JOIN_TYPE_RIGHT == pInfo->joinType ? 1 : 0;
  } else if (JOIN_STYPE_SEMI == pInfo->subType) {
    side = -1;
  } else if (JOIN_TYPE_LEFT == pInfo->joinType || JOIN_TYPE_FULL == pInfo->joinType) {
    side = pInfo->emitSide;
  } else if (JOIN_TYPE_RIGHT == pInfo->joinType) {
    side = 1;
  }
  while (side >= 0) {
    int32_t numBlocks = taosArrayGetSize(pInfo->pBlocks[side]);
    while (pInfo->emitRow < pInfo->totalRows[side]) {
      if (isTaskKilled(pOperator->pTaskInfo)) return pOperator->pTaskInfo->code;
      while (pInfo->emitBlock < numBlocks) {
        SSDataBlock* pCurBlock = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[side], pInfo->emitBlock);
        if (pInfo->emitBlockRow < pCurBlock->info.rows) break;
        pInfo->emitBlock++;
        pInfo->emitBlockRow = 0;
      }
      if (pInfo->emitBlock >= numBlocks) {
        return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      }
      SSDataBlock* pSrcBlock = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[side], pInfo->emitBlock);
      int32_t      srcRow = pInfo->emitBlockRow++;
      int32_t      row = pInfo->emitRow++;
      bool         emit = JOIN_STYPE_SEMI == pInfo->subType ? pInfo->matched[side][row] : !pInfo->matched[side][row];
      if (!emit) continue;
      int32_t code = thetaAppendUnmatchedAt(pInfo, side, pSrcBlock, srcRow);
      if (code) return code;
      if (pInfo->pFinFilter) {
        code = doFilter(pInfo->pCandidates, pInfo->pFinFilter, NULL, NULL);
        if (code) return code;
      }
      if (pInfo->pCandidates->info.rows > 0) {
        *ppResult = pInfo->pCandidates;
        return TSDB_CODE_SUCCESS;
      }
    }
    if (JOIN_TYPE_FULL == pInfo->joinType && 0 == side) {
      pInfo->emitSide = 1;
      pInfo->emitRow = 0;
      pInfo->emitBlock = 0;
      pInfo->emitBlockRow = 0;
      side = 1;
    } else {
      side = -1;
    }
  }
  setOperatorCompleted(pOperator);
  return TSDB_CODE_SUCCESS;
}

static void thetaClearInputs(SThetaJoinInfo* pInfo) {
  thetaFreeSortIndices(pInfo);
  for (int32_t side = 0; side < 2; ++side) {
    if (pInfo->pBlocks[side]) {
      for (int32_t i = 0; i < taosArrayGetSize(pInfo->pBlocks[side]); ++i) {
        blockDataDestroy(*(SSDataBlock**)taosArrayGet(pInfo->pBlocks[side], i));
      }
      taosArrayDestroy(pInfo->pBlocks[side]);
      pInfo->pBlocks[side] = NULL;
    }
    taosMemoryFreeClear(pInfo->matched[side]);
    pInfo->totalRows[side] = 0;
    pInfo->lastRow[side] = 0;
  }
}

static int32_t resetThetaJoinOperState(SOperatorInfo* pOperator) {
  SThetaJoinInfo* pInfo = pOperator->info;
  thetaClearInputs(pInfo);
  blockDataCleanup(pInfo->pCandidates);
  pInfo->leftBlock = 0;
  pInfo->rightBlock = 0;
  pInfo->leftRow = 0;
  pInfo->rightRow = 0;
  pInfo->emitSide = 0;
  pInfo->emitRow = 0;
  pInfo->emitBlock = 0;
  pInfo->emitBlockRow = 0;
  pInfo->sortLeftIdx = 0;
  pInfo->sortWinLo = 0;
  pInfo->sortWinHi = 0;
  pInfo->sortWinCur = 0;
  pInfo->sortWinReady = false;
  pInfo->useSortWindow = false;
  pInfo->fallbackToNestedLoop = false;
  pInfo->skippedSort[0] = false;
  pInfo->skippedSort[1] = false;
  pInfo->candidatePairs = 0;
  pInfo->loaded = false;
  pInfo->done = false;
  return TSDB_CODE_SUCCESS;
}

static void thetaDestroy(void* param) {
  SThetaJoinInfo* pInfo = param;
  if (NULL == pInfo) return;
  thetaClearInputs(pInfo);
  filterFreeInfo(pInfo->pOnFilter);
  filterFreeInfo(pInfo->pFinFilter);
  blockDataDestroy(pInfo->pCandidates);
  nodesDestroyList(pInfo->pTargets);
  taosMemoryFree(pInfo);
}

int32_t createThetaJoinOperatorInfo(SOperatorInfo** pDownstream, int32_t numOfDownstream,
                                    SThetaJoinPhysiNode* pJoinNode, SExecTaskInfo* pTaskInfo,
                                    SOperatorInfo** pOptrInfo) {
  if (numOfDownstream != 2) return TSDB_CODE_INVALID_PARA;
  int32_t code = TSDB_CODE_SUCCESS;
  *pOptrInfo = NULL;
  SThetaJoinInfo* pInfo = taosMemoryCalloc(1, sizeof(SThetaJoinInfo));
  SOperatorInfo* pOperator = taosMemoryCalloc(1, sizeof(SOperatorInfo));
  if (NULL == pInfo || NULL == pOperator) {
    code = terrno;
    goto _error;
  }
  pInfo->joinType = pJoinNode->joinType;
  pInfo->subType = pJoinNode->subType;
  // Theta reuses these fields for direct-child DataBlock IDs, not column slots.
  pInfo->inputBlockId[0] = pJoinNode->leftPrimSlotId;
  pInfo->inputBlockId[1] = pJoinNode->rightPrimSlotId;
  code = thetaValidateSortKeyConfig(pJoinNode, pInfo);
  if (code) goto _error;
  // Projection expressions are evaluated above the JOIN; its targets must
  // identify columns from one of the two input blocks.
  SNode* pTargetNode = NULL;
  FOREACH(pTargetNode, pJoinNode->pTargets) {
    if (QUERY_NODE_TARGET != nodeType(pTargetNode)) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _error;
    }
    SNode* pExpr = ((STargetNode*)pTargetNode)->pExpr;
    if (NULL == pExpr || QUERY_NODE_COLUMN != nodeType(pExpr) ||
        (((SColumnNode*)pExpr)->dataBlockId != pInfo->inputBlockId[0] &&
         ((SColumnNode*)pExpr)->dataBlockId != pInfo->inputBlockId[1])) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _error;
    }
  }
  code = nodesCloneList(pJoinNode->pTargets, &pInfo->pTargets);
  if (code) goto _error;
  pInfo->pCandidates = createDataBlockFromDescNode(pJoinNode->node.pOutputDataBlockDesc);
  if (NULL == pInfo->pCandidates) { code = terrno; goto _error; }
  code = blockDataEnsureCapacity(pInfo->pCandidates, THETA_JOIN_BLOCK_ROWS);
  if (code) goto _error;
  code = filterInitFromNode(pJoinNode->pFullOnCond, &pInfo->pOnFilter, 0, pTaskInfo->pStreamRuntimeInfo);
  if (code) goto _error;
  filterSetExecContext(pInfo->pOnFilter, pTaskInfo, isTaskKilled);
  code = filterInitFromNode(pJoinNode->node.pConditions, &pInfo->pFinFilter, 0, pTaskInfo->pStreamRuntimeInfo);
  if (code) goto _error;
  filterSetExecContext(pInfo->pFinFilter, pTaskInfo, isTaskKilled);
  setOperatorInfo(pOperator, "ThetaJoinOperator", QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN, false, OP_NOT_OPENED, pInfo,
                  pTaskInfo);
  code = appendDownstream(pOperator, pDownstream, numOfDownstream);
  if (code) goto _error;
  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, thetaJoinNext, NULL, thetaDestroy, optrDefaultBufFn, NULL,
                                         optrDefaultGetNextExtFn, NULL);
  setOperatorResetStateFn(pOperator, resetThetaJoinOperState);
  *pOptrInfo = pOperator;
  return TSDB_CODE_SUCCESS;

_error:
  thetaDestroy(pInfo);
  destroyOperatorAndDownstreams(pOperator, pDownstream, numOfDownstream);
  pTaskInfo->code = code;
  return code;
}

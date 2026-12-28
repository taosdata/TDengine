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

#define THETA_JOIN_BLOCK_ROWS   65536
#define THETA_CANCEL_CHECK_MASK 1023

/*
 * Count-only fast path.
 *
 * The generic count path materialises every candidate pair as a row of the join's candidate
 * block and then runs the ON filter over it. For a join whose ON clause is a conjunction of
 * plain column comparisons those rows are pure overhead: the count can be computed by walking
 * the two input column arrays directly. This structure holds the parsed comparisons; the
 * builder fills it when the clause is a cross-side comparison of fixed-width columns.
 */
typedef struct SThetaFastCmp {
  int8_t  op;       // OP_TYPE_*
  int8_t  type;     // TSDB_DATA_TYPE_*
  int8_t  sideA;    // 0 = left input, 1 = right input
  int16_t slotA;    // slot in that input's block
  int8_t  sideB;
  int16_t slotB;
} SThetaFastCmp;

#define THETA_FAST_CMP_MAX 8

/*
 * Pre-resolved output column for the CROSS/inner fast path: each target is a plain input column,
 * so a batch copy only needs the destination column and which side it reads from.
 */
typedef struct SThetaCrossOutCol {
  int16_t dstSlot;
  int16_t srcSlot;
  int8_t  side;
} SThetaCrossOutCol;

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

  // Count-only mode: publish one BIGINT row with the joined row count instead of the rows.
  bool            countOnly;
  bool            countRowOnly;  // no ON/final filter: inputs are counted, never materialized
  // Count-only fast path: the ON clause is a conjunction of cross-input column comparisons of
  // fixed-width columns, so the count is computed directly over the input blocks.
  bool            fastCountValid;
  int32_t         fastCmpNum;
  SThetaFastCmp   fastCmp[THETA_FAST_CMP_MAX];
  int64_t         outBlkId;
  int16_t         countSlotId;
  int64_t         countRows;
  SSDataBlock*    pCountBlk;
  // Inner join without ON/final filters over fixed-width column targets: append whole chunks of
  // rows column-wise instead of copying one column value at a time.
  bool            crossFast;
  bool            needMatched;
  int32_t         crossOutNum;
  SThetaCrossOutCol* pCrossOut;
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

static bool thetaFastFixedWidthType(int8_t type) {
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT:
    case TSDB_DATA_TYPE_SMALLINT:
    case TSDB_DATA_TYPE_INT:
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP:
    case TSDB_DATA_TYPE_UTINYINT:
    case TSDB_DATA_TYPE_USMALLINT:
    case TSDB_DATA_TYPE_UINT:
    case TSDB_DATA_TYPE_UBIGINT:
    case TSDB_DATA_TYPE_FLOAT:
    case TSDB_DATA_TYPE_DOUBLE:
      return true;
    default:
      return false;
  }
}

/* Map a condition column's candidate-block slot back to (input side, source slot, type). */
static bool thetaFastMapCondSlot(const SThetaJoinInfo* pInfo, int16_t condSlot, int8_t* pSide, int16_t* pSrcSlot,
                                 int8_t* pType) {
  SNode* pNode = NULL;
  FOREACH(pNode, pInfo->pTargets) {
    const STargetNode* pTarget = (const STargetNode*)pNode;
    if (pTarget->slotId != condSlot || QUERY_NODE_COLUMN != nodeType(pTarget->pExpr)) {
      continue;
    }
    const SColumnNode* pCol = (const SColumnNode*)pTarget->pExpr;
    if (pCol->dataBlockId == pInfo->inputBlockId[0]) {
      *pSide = 0;
    } else if (pCol->dataBlockId == pInfo->inputBlockId[1]) {
      *pSide = 1;
    } else {
      return false;
    }
    *pSrcSlot = pCol->slotId;
    *pType = pCol->node.resType.type;
    return true;
  }
  return false;
}

static bool thetaFastBuildCond(SThetaJoinInfo* pInfo, SNode* pCond) {
  if (NULL == pCond) {
    return false;
  }
  if (QUERY_NODE_LOGIC_CONDITION == nodeType(pCond)) {
    SLogicConditionNode* pLogic = (SLogicConditionNode*)pCond;
    if (LOGIC_COND_TYPE_AND != pLogic->condType || NULL == pLogic->pParameterList ||
        LIST_LENGTH(pLogic->pParameterList) <= 0) {
      return false;
    }
    SNode* pChild = NULL;
    FOREACH(pChild, pLogic->pParameterList) {
      if (!thetaFastBuildCond(pInfo, pChild)) {
        return false;
      }
    }
    return true;
  }
  if (QUERY_NODE_OPERATOR != nodeType(pCond)) {
    return false;
  }
  SOperatorNode* pOp = (SOperatorNode*)pCond;
  if (pOp->opType < OP_TYPE_GREATER_THAN || pOp->opType > OP_TYPE_NOT_EQUAL) {
    return false;
  }
  if (NULL == pOp->pLeft || NULL == pOp->pRight || QUERY_NODE_COLUMN != nodeType(pOp->pLeft) ||
      QUERY_NODE_COLUMN != nodeType(pOp->pRight)) {
    return false;
  }
  if (pInfo->fastCmpNum >= THETA_FAST_CMP_MAX) {
    return false;
  }
  int16_t slotA = ((const SColumnNode*)pOp->pLeft)->slotId;
  int16_t slotB = ((const SColumnNode*)pOp->pRight)->slotId;
  int8_t  sideA = 0, sideB = 0, typeA = 0, typeB = 0;
  int16_t srcA = 0, srcB = 0;
  if (!thetaFastMapCondSlot(pInfo, slotA, &sideA, &srcA, &typeA) ||
      !thetaFastMapCondSlot(pInfo, slotB, &sideB, &srcB, &typeB)) {
    return false;
  }
  if (sideA == sideB || typeA != typeB || !thetaFastFixedWidthType(typeA)) {
    return false;
  }
  SThetaFastCmp* pCmp = &pInfo->fastCmp[pInfo->fastCmpNum++];
  pCmp->op = (int8_t)pOp->opType;
  pCmp->type = typeA;
  pCmp->sideA = sideA;
  pCmp->slotA = srcA;
  pCmp->sideB = sideB;
  pCmp->slotB = srcB;
  return true;
}

static FORCE_INLINE bool thetaFastCompareOne(const char* pa, const char* pb, int8_t op, int8_t type) {
  int32_t cmp = 0;
  switch (type) {
    case TSDB_DATA_TYPE_TINYINT:   cmp = *(const int8_t*)pa < *(const int8_t*)pb ? -1 : (*(const int8_t*)pa > *(const int8_t*)pb ? 1 : 0); break;
    case TSDB_DATA_TYPE_SMALLINT:  cmp = *(const int16_t*)pa < *(const int16_t*)pb ? -1 : (*(const int16_t*)pa > *(const int16_t*)pb ? 1 : 0); break;
    case TSDB_DATA_TYPE_INT:       cmp = *(const int32_t*)pa < *(const int32_t*)pb ? -1 : (*(const int32_t*)pa > *(const int32_t*)pb ? 1 : 0); break;
    case TSDB_DATA_TYPE_BIGINT:
    case TSDB_DATA_TYPE_TIMESTAMP: cmp = *(const int64_t*)pa < *(const int64_t*)pb ? -1 : (*(const int64_t*)pa > *(const int64_t*)pb ? 1 : 0); break;
    case TSDB_DATA_TYPE_UTINYINT:  cmp = *(const uint8_t*)pa < *(const uint8_t*)pb ? -1 : (*(const uint8_t*)pa > *(const uint8_t*)pb ? 1 : 0); break;
    case TSDB_DATA_TYPE_USMALLINT: cmp = *(const uint16_t*)pa < *(const uint16_t*)pb ? -1 : (*(const uint16_t*)pa > *(const uint16_t*)pb ? 1 : 0); break;
    case TSDB_DATA_TYPE_UINT:      cmp = *(const uint32_t*)pa < *(const uint32_t*)pb ? -1 : (*(const uint32_t*)pa > *(const uint32_t*)pb ? 1 : 0); break;
    case TSDB_DATA_TYPE_UBIGINT:   cmp = *(const uint64_t*)pa < *(const uint64_t*)pb ? -1 : (*(const uint64_t*)pa > *(const uint64_t*)pb ? 1 : 0); break;
    case TSDB_DATA_TYPE_FLOAT:     cmp = *(const float*)pa < *(const float*)pb ? -1 : (*(const float*)pa > *(const float*)pb ? 1 : 0); break;
    case TSDB_DATA_TYPE_DOUBLE:    cmp = *(const double*)pa < *(const double*)pb ? -1 : (*(const double*)pa > *(const double*)pb ? 1 : 0); break;
    default: return false;
  }
  switch (op) {
    case OP_TYPE_GREATER_THAN:  return cmp > 0;
    case OP_TYPE_GREATER_EQUAL: return cmp >= 0;
    case OP_TYPE_LOWER_THAN:    return cmp < 0;
    case OP_TYPE_LOWER_EQUAL:   return cmp <= 0;
    case OP_TYPE_EQUAL:         return cmp == 0;
    case OP_TYPE_NOT_EQUAL:     return cmp != 0;
    default: return false;
  }
}

static bool thetaFastColumnHasNulls(const SColumnInfoData* pCol, int32_t rows) {
  if (!pCol->hasNull || pCol->nullbitmap == NULL || rows <= 0) {
    return false;
  }
  const uint8_t* bm = (const uint8_t*)pCol->nullbitmap;
  int32_t fullBytes = rows >> 3;
  for (int32_t i = 0; i < fullBytes; ++i) {
    if (bm[i] != 0) {
      return true;
    }
  }
  int32_t rem = rows & 7;
  if (rem > 0) {
    uint8_t mask = (uint8_t)(0xFFu << (8 - rem));
    if ((bm[fullBytes] & mask) != 0) {
      return true;
    }
  }
  return false;
}

static uint8_t thetaFastCmpMask(int8_t op) {
  switch (op) {
    case OP_TYPE_GREATER_THAN:  return (uint8_t)(1u << 2);
    case OP_TYPE_GREATER_EQUAL: return (uint8_t)((1u << 1) | (1u << 2));
    case OP_TYPE_LOWER_THAN:    return (uint8_t)(1u << 0);
    case OP_TYPE_LOWER_EQUAL:   return (uint8_t)((1u << 0) | (1u << 1));
    case OP_TYPE_EQUAL:         return (uint8_t)(1u << 1);
    case OP_TYPE_NOT_EQUAL:     return (uint8_t)((1u << 0) | (1u << 2));
    default:                    return 0;
  }
}

static int8_t thetaFastFlipOp(int8_t op) {
  switch (op) {
    case OP_TYPE_GREATER_THAN:  return OP_TYPE_LOWER_THAN;
    case OP_TYPE_GREATER_EQUAL: return OP_TYPE_LOWER_EQUAL;
    case OP_TYPE_LOWER_THAN:    return OP_TYPE_GREATER_THAN;
    case OP_TYPE_LOWER_EQUAL:   return OP_TYPE_GREATER_EQUAL;
    default:                    return op;
  }
}

/*
 * Fast count when every ON comparison is a signed 64-bit column pair without NULLs: hoist the
 * type, operator and left row out of the right-row loop. Outer joins only need the matched set
 * of the side their formula reads, and SEMI/ANTI only need to know whether a row matches at all.
 */
static bool thetaFastCountPairsInt64(SThetaJoinInfo* pInfo, bool* pLeftMatched, bool* pRightMatched,
                                     int64_t* pOut) {
  int32_t n = pInfo->fastCmpNum;
  if (n <= 0 || n > THETA_FAST_CMP_MAX) {
    return false;
  }
  int16_t lSlot[THETA_FAST_CMP_MAX];
  int16_t rSlot[THETA_FAST_CMP_MAX];
  uint8_t masks[THETA_FAST_CMP_MAX];
  for (int32_t k = 0; k < n; ++k) {
    const SThetaFastCmp* pCmp = &pInfo->fastCmp[k];
    if (pCmp->type != TSDB_DATA_TYPE_BIGINT && pCmp->type != TSDB_DATA_TYPE_TIMESTAMP) {
      return false;
    }
    int8_t op = pCmp->op;
    if (pCmp->sideA == 0) {
      lSlot[k] = pCmp->slotA;
      rSlot[k] = pCmp->slotB;
    } else {
      lSlot[k] = pCmp->slotB;
      rSlot[k] = pCmp->slotA;
      op = thetaFastFlipOp(op);
    }
    masks[k] = thetaFastCmpMask(op);
    if (masks[k] == 0) {
      return false;
    }
  }
  for (int32_t side = 0; side < 2; ++side) {
    SArray* blocks = pInfo->pBlocks[side];
    for (int32_t bi = 0; bi < taosArrayGetSize(blocks); ++bi) {
      SSDataBlock* pBlock = *(SSDataBlock**)taosArrayGet(blocks, bi);
      if (pBlock->info.rows <= 0) {
        continue;
      }
      for (int32_t k = 0; k < n; ++k) {
        int16_t slot = side == 0 ? lSlot[k] : rSlot[k];
        if (slot < 0 || slot >= taosArrayGetSize(pBlock->pDataBlock)) {
          return false;
        }
        SColumnInfoData* pCol = taosArrayGet(pBlock->pDataBlock, slot);
        if (pCol == NULL || pCol->pData == NULL || pCol->info.bytes != 8 ||
            (pCol->info.type != TSDB_DATA_TYPE_BIGINT && pCol->info.type != TSDB_DATA_TYPE_TIMESTAMP) ||
            thetaFastColumnHasNulls(pCol, pBlock->info.rows)) {
          return false;
        }
      }
    }
  }

  bool needPairs = JOIN_STYPE_SEMI != pInfo->subType && JOIN_STYPE_ANTI != pInfo->subType;
  bool needL = false;
  bool needR = false;
  if (!needPairs) {
    if (pInfo->joinType == JOIN_TYPE_RIGHT) {
      needR = true;
    } else {
      needL = true;
    }
  } else if (pInfo->joinType == JOIN_TYPE_LEFT) {
    needL = true;
  } else if (pInfo->joinType == JOIN_TYPE_RIGHT) {
    needR = true;
  } else if (pInfo->joinType == JOIN_TYPE_FULL) {
    needL = true;
    needR = true;
  }

  int64_t count = 0;
  int32_t leftBlocks = taosArrayGetSize(pInfo->pBlocks[0]);
  int32_t rightBlocks = taosArrayGetSize(pInfo->pBlocks[1]);
  int32_t leftBase = 0;
  for (int32_t li = 0; li < leftBlocks; ++li) {
    SSDataBlock* pLeft = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[0], li);
    int32_t leftRows = pLeft->info.rows;
    if (leftRows <= 0) {
      continue;
    }
    int32_t rightBase = 0;
    for (int32_t ri = 0; ri < rightBlocks; ++ri) {
      SSDataBlock* pRight = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[1], ri);
      int32_t rightRows = pRight->info.rows;
      if (rightRows <= 0) {
        continue;
      }
      const int64_t* lCols[THETA_FAST_CMP_MAX];
      const int64_t* rCols[THETA_FAST_CMP_MAX];
      for (int32_t k = 0; k < n; ++k) {
        SColumnInfoData* pLC = taosArrayGet(pLeft->pDataBlock, lSlot[k]);
        SColumnInfoData* pRC = taosArrayGet(pRight->pDataBlock, rSlot[k]);
        lCols[k] = (const int64_t*)pLC->pData;
        rCols[k] = (const int64_t*)pRC->pData;
      }
      for (int32_t i = 0; i < leftRows; ++i) {
        int64_t lv[THETA_FAST_CMP_MAX];
        for (int32_t k = 0; k < n; ++k) {
          lv[k] = lCols[k][i];
        }
        int64_t ci = 0;
        for (int32_t j = 0; j < rightRows; ++j) {
          bool match = true;
          for (int32_t k = 0; k < n; ++k) {
            int64_t rv = rCols[k][j];
            int32_t cmp = (lv[k] > rv) - (lv[k] < rv);
            if (((masks[k] >> (cmp + 1)) & 1u) == 0) {
              match = false;
              break;
            }
          }
          if (match) {
            if (!needPairs) {
              if (needL) {
                if (pLeftMatched) {
                  pLeftMatched[leftBase + i] = true;
                }
              } else if (needR && pRightMatched) {
                pRightMatched[rightBase + j] = true;
              }
              if (needL) {
                break;
              }
              continue;
            }
            ++ci;
            if (needR && pRightMatched) {
              pRightMatched[rightBase + j] = true;
            }
          }
        }
        if (!needPairs && needL) {
          // The break above records the match directly; nothing else to accumulate.
          continue;
        }
        if (needPairs) {
          count += ci;
          if (needL && ci > 0 && pLeftMatched) {
            pLeftMatched[leftBase + i] = true;
          }
        }
      }
      rightBase += rightRows;
    }
    leftBase += leftRows;
  }
  *pOut = count;
  return true;
}

/*
 * Count matching pairs directly over the loaded input blocks, recording which rows matched
 * (needed by the outer/semi/anti count formulas). Returns the pair count, or -1 on a slot error.
 */
static int64_t thetaFastCountPairsGeneric(SThetaJoinInfo* pInfo, bool* pLeftMatched, bool* pRightMatched) {
  int64_t count = 0;
  int32_t leftBlocks = taosArrayGetSize(pInfo->pBlocks[0]);
  int32_t rightBlocks = taosArrayGetSize(pInfo->pBlocks[1]);
  int32_t leftBase = 0;
  for (int32_t li = 0; li < leftBlocks; ++li) {
    SSDataBlock* pLeft = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[0], li);
    int32_t leftRows = pLeft->info.rows;
    int32_t rightBase = 0;
    for (int32_t ri = 0; ri < rightBlocks; ++ri) {
      SSDataBlock* pRight = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[1], ri);
      int32_t rightRows = pRight->info.rows;
      /* Resolve each comparison's columns once per block pair. */
      SColumnInfoData* pColA[THETA_FAST_CMP_MAX];
      SColumnInfoData* pColB[THETA_FAST_CMP_MAX];
      for (int32_t k = 0; k < pInfo->fastCmpNum; ++k) {
        const SThetaFastCmp* pCmp = &pInfo->fastCmp[k];
        SSDataBlock* pA = (0 == pCmp->sideA) ? pLeft : pRight;
        SSDataBlock* pB = (0 == pCmp->sideB) ? pLeft : pRight;
        pColA[k] = taosArrayGet(pA->pDataBlock, pCmp->slotA);
        pColB[k] = taosArrayGet(pB->pDataBlock, pCmp->slotB);
        if (NULL == pColA[k] || NULL == pColB[k]) {
          return -1;
        }
      }
      for (int32_t i = 0; i < leftRows; ++i) {
        for (int32_t j = 0; j < rightRows; ++j) {
          bool match = true;
          for (int32_t k = 0; k < pInfo->fastCmpNum; ++k) {
            const SThetaFastCmp* pCmp = &pInfo->fastCmp[k];
            SColumnInfoData* pA = pColA[k];
            SColumnInfoData* pB = pColB[k];
            int32_t rowA = (0 == pCmp->sideA) ? i : j;
            int32_t rowB = (0 == pCmp->sideB) ? i : j;
            if (colDataIsNull_s(pA, rowA) || colDataIsNull_s(pB, rowB) ||
                !thetaFastCompareOne((const char*)pA->pData + (int64_t)rowA * pA->info.bytes,
                                     (const char*)pB->pData + (int64_t)rowB * pB->info.bytes,
                                     pCmp->op, pCmp->type)) {
              match = false;
              break;
            }
          }
          if (match) {
            ++count;
            if (pLeftMatched != NULL) {
              pLeftMatched[leftBase + i] = true;
            }
            if (pRightMatched != NULL) {
              pRightMatched[rightBase + j] = true;
            }
          }
        }
      }
      rightBase += rightRows;
    }
    leftBase += leftRows;
  }
  return count;
}

static int64_t thetaFastCountPairs(SThetaJoinInfo* pInfo, bool* pLeftMatched, bool* pRightMatched) {
  int64_t fastCount = 0;
  if (thetaFastCountPairsInt64(pInfo, pLeftMatched, pRightMatched, &fastCount)) {
    return fastCount;
  }
  return thetaFastCountPairsGeneric(pInfo, pLeftMatched, pRightMatched);
}

/* Final count of the join type, from the pair count and the matched row sets. */
static int64_t thetaFastFinalCount(const SThetaJoinInfo* pInfo, int64_t pairs) {
  int64_t leftRows = pInfo->totalRows[0];
  int64_t rightRows = pInfo->totalRows[1];
  int64_t unmatchedLeft = 0;
  int64_t unmatchedRight = 0;
  for (int64_t i = 0; pInfo->matched[0] != NULL && i < leftRows; ++i) {
    if (!pInfo->matched[0][i]) {
      ++unmatchedLeft;
    }
  }
  for (int64_t i = 0; pInfo->matched[1] != NULL && i < rightRows; ++i) {
    if (!pInfo->matched[1][i]) {
      ++unmatchedRight;
    }
  }

  if (JOIN_STYPE_ANTI == pInfo->subType) {
    return JOIN_TYPE_RIGHT == pInfo->joinType ? unmatchedRight : unmatchedLeft;
  }
  if (JOIN_STYPE_SEMI == pInfo->subType) {
    return JOIN_TYPE_RIGHT == pInfo->joinType ? rightRows - unmatchedRight : leftRows - unmatchedLeft;
  }
  switch (pInfo->joinType) {
    case JOIN_TYPE_INNER:
      return pairs;
    case JOIN_TYPE_LEFT:
      return pairs + unmatchedLeft;
    case JOIN_TYPE_RIGHT:
      return pairs + unmatchedRight;
    case JOIN_TYPE_FULL:
      return pairs + unmatchedLeft + unmatchedRight;
    default:
      return pairs;
  }
}

/* Whether the parsed ON clause can drive the direct count for this join type. */
static bool thetaFastJoinTypeOk(const SThetaJoinInfo* pInfo) {
  if (JOIN_STYPE_ASOF == pInfo->subType || JOIN_STYPE_WIN == pInfo->subType) {
    return false;
  }
  if (JOIN_STYPE_SEMI == pInfo->subType || JOIN_STYPE_ANTI == pInfo->subType) {
    return JOIN_TYPE_LEFT == pInfo->joinType || JOIN_TYPE_RIGHT == pInfo->joinType;
  }
  return true;
}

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

/* A column may carry the conservative hasNull flag even when no row is actually NULL. */
static bool thetaColAllNonNull(const SColumnInfoData* pCol, int32_t rows) {
  if (NULL == pCol) return false;
  if (!pCol->hasNull) return true;
  for (int32_t i = 0; i < rows; ++i) {
    if (colDataIsNull_s(pCol, i)) return false;
  }
  return true;
}

/*
 * Column-wise batch builder for an INNER join with no ON/final filters. Every output column is
 * copied from one input side: left columns repeat one value across the right-row chunk,
 * right columns are a contiguous memcpy of the right block. Both avoid the per-row expression
 * target walk and colDataSetVal call that dominated the row-at-a-time builder.
 */
static int32_t thetaBuildCrossFast(SThetaJoinInfo* pInfo) {
  blockDataCleanup(pInfo->pCandidates);
  int32_t leftBlocks = taosArrayGetSize(pInfo->pBlocks[0]);
  int32_t rightBlocks = taosArrayGetSize(pInfo->pBlocks[1]);
  if (rightBlocks <= 0) {
    pInfo->done = true;
    return TSDB_CODE_SUCCESS;
  }
  SSDataBlock* pCand = pInfo->pCandidates;
  while (pInfo->leftBlock < leftBlocks && pCand->info.rows < THETA_JOIN_BLOCK_ROWS) {
    SSDataBlock* pLeft = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[0], pInfo->leftBlock);
    if (pInfo->leftRow >= pLeft->info.rows) {
      pInfo->leftRow = 0;
      pInfo->leftBlock++;
      continue;
    }
    SSDataBlock* pRight = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[1], pInfo->rightBlock);
    if (pInfo->rightRow >= pRight->info.rows) {
      pInfo->rightRow = 0;
      pInfo->rightBlock++;
      if (pInfo->rightBlock >= rightBlocks) {
        pInfo->rightBlock = 0;
        pInfo->leftRow++;
      }
      continue;
    }
    int32_t dstRow = pCand->info.rows;
    int32_t room = THETA_JOIN_BLOCK_ROWS - dstRow;
    int32_t rightAvail = pRight->info.rows - pInfo->rightRow;
    int32_t n = TMIN(room, rightAvail);
    for (int32_t k = 0; k < pInfo->crossOutNum; ++k) {
      const SThetaCrossOutCol* pOut = &pInfo->pCrossOut[k];
      SColumnInfoData*         pDst = (SColumnInfoData*)taosArrayGet(pCand->pDataBlock, pOut->dstSlot);
      if (0 == pOut->side) {
        SColumnInfoData* pSrc = (SColumnInfoData*)taosArrayGet(pLeft->pDataBlock, pOut->srcSlot);
        if (NULL == pSrc || NULL == pDst) {
          return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        }
        int32_t code = colDataCopyNItems(pDst, dstRow, colDataGetData(pSrc, pInfo->leftRow), n, false);
        if (code) {
          return code;
        }
      } else {
        SColumnInfoData* pSrc = (SColumnInfoData*)taosArrayGet(pRight->pDataBlock, pOut->srcSlot);
        if (NULL == pSrc || NULL == pDst) {
          return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        }
        int32_t bytes = pDst->info.bytes;
        memcpy((char*)pDst->pData + (int64_t)dstRow * bytes,
               (const char*)pSrc->pData + (int64_t)pInfo->rightRow * bytes, (size_t)n * bytes);
      }
    }
    pCand->info.rows += n;
    pInfo->candidatePairs += n;
    pInfo->rightRow += n;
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

static int32_t thetaBuildSortBatch(SThetaJoinInfo* pInfo, SExecTaskInfo* pTaskInfo) {
  blockDataCleanup(pInfo->pCandidates);
  uint32_t work = 0;
  int32_t batchRows = (!pInfo->countOnly && JOIN_TYPE_INNER == pInfo->joinType &&
                       JOIN_STYPE_NONE == pInfo->subType)
                          ? THETA_JOIN_BLOCK_ROWS
                          : 1;
  while (pInfo->sortLeftIdx < pInfo->sortCount[0] && pInfo->pCandidates->info.rows < batchRows) {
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
  if (pInfo->crossFast) {
    return thetaBuildCrossFast(pInfo);
  }
  blockDataCleanup(pInfo->pCandidates);
  int32_t leftBlocks = taosArrayGetSize(pInfo->pBlocks[0]);
  int32_t rightBlocks = taosArrayGetSize(pInfo->pBlocks[1]);
  /*
   * Only an inner join can fill a whole block in one round: the unmatched-row bookkeeping tracks
   * one lastRow pair per batch, which is exact for an inner join (it emits no unmatched rows)
   * and must stay one pair per round for LEFT/RIGHT/FULL/SEMI/ANTI. A one-row block forces the
   * projection above it (and the fetch path) to process every pair separately.
   */
  int32_t batchRows = (!pInfo->countOnly && JOIN_TYPE_INNER == pInfo->joinType &&
                       JOIN_STYPE_NONE == pInfo->subType)
                          ? THETA_JOIN_BLOCK_ROWS
                          : 1;
  while (pInfo->leftBlock < leftBlocks && pInfo->pCandidates->info.rows < batchRows) {
    SSDataBlock* pLeft = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[0], pInfo->leftBlock);
    if (pInfo->leftRow >= pLeft->info.rows) {
      pInfo->leftRow = 0;
      pInfo->leftBlock++;
      continue;
    }

    SSDataBlock* pRight = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[1], pInfo->rightBlock);
    if (pInfo->needMatched) {
      pInfo->lastRow[0] = thetaFlatRow(pInfo, 0, pInfo->leftBlock, pInfo->leftRow);
      pInfo->lastRow[1] = thetaFlatRow(pInfo, 1, pInfo->rightBlock, pInfo->rightRow);
    }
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

static int32_t thetaJoinCountNext(SOperatorInfo* pOperator, SSDataBlock** ppResult);

static int32_t thetaJoinNext(SOperatorInfo* pOperator, SSDataBlock** ppResult) {
  SThetaJoinInfo* pInfo = pOperator->info;
  if (pInfo->countOnly) {
    return thetaJoinCountNext(pOperator, ppResult);
  }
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
      if (pInfo->needMatched) {
        pInfo->matched[side] = taosMemoryCalloc(pInfo->totalRows[side], sizeof(bool));
        if (pInfo->totalRows[side] > 0 && NULL == pInfo->matched[side]) return terrno;
      }
    }
    if (pInfo->crossFast) {
      for (int32_t k = 0; k < pInfo->crossOutNum && pInfo->crossFast; ++k) {
        const SThetaCrossOutCol* pOut = &pInfo->pCrossOut[k];
        for (int32_t side = 0; side < 2 && pInfo->crossFast; ++side) {
          if (pOut->side != side) continue;
          for (int32_t i = 0; i < taosArrayGetSize(pInfo->pBlocks[side]); ++i) {
            SSDataBlock* pBlk = *(SSDataBlock**)taosArrayGet(pInfo->pBlocks[side], i);
            SColumnInfoData* pCol = (SColumnInfoData*)taosArrayGet(pBlk->pDataBlock, pOut->srcSlot);
            if (!thetaColAllNonNull(pCol, pBlk->info.rows)) {
              pInfo->crossFast = false;
              break;
            }
          }
        }
      }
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
      if (pInfo->needMatched) {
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
      } else {
        if (pInfo->pFinFilter) {
          code = doFilter(pInfo->pCandidates, pInfo->pFinFilter, NULL, NULL);
          if (code) return code;
        }
        if (pInfo->pCandidates->info.rows > 0) {
          *ppResult = pInfo->pCandidates;
          return TSDB_CODE_SUCCESS;
        }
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

static int32_t thetaCountInput(SOperatorInfo* pOperator, SThetaJoinInfo* pInfo, int32_t side) {
  while (true) {
    SSDataBlock* pBlock = NULL;
    int32_t      code = thetaGetNextDownstreamBlock(pOperator, side, &pBlock);
    if (code) {
      return code;
    }
    if (NULL == pBlock) {
      break;
    }
    if (pBlock->info.rows > INT32_MAX - pInfo->totalRows[side]) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    pInfo->totalRows[side] += (int32_t)pBlock->info.rows;
  }
  return TSDB_CODE_SUCCESS;
}

static int64_t thetaCountMul(int64_t left, int64_t right) {
  return (int64_t)((uint64_t)left * (uint64_t)right);
}

static int64_t thetaClosedFormCount(const SThetaJoinInfo* pInfo) {
  int64_t leftRows = pInfo->totalRows[0];
  int64_t rightRows = pInfo->totalRows[1];

  if (JOIN_STYPE_SEMI == pInfo->subType) {
    return JOIN_TYPE_RIGHT == pInfo->joinType ? (leftRows > 0 ? rightRows : 0)
                                              : (rightRows > 0 ? leftRows : 0);
  }
  if (JOIN_STYPE_ANTI == pInfo->subType) {
    return JOIN_TYPE_RIGHT == pInfo->joinType ? (leftRows > 0 ? 0 : rightRows)
                                              : (rightRows > 0 ? 0 : leftRows);
  }

  int64_t pairs = thetaCountMul(leftRows, rightRows);
  switch (pInfo->joinType) {
    case JOIN_TYPE_INNER:
      return pairs;
    case JOIN_TYPE_LEFT:
      return pairs + (rightRows > 0 ? 0 : leftRows);
    case JOIN_TYPE_RIGHT:
      return pairs + (leftRows > 0 ? 0 : rightRows);
    case JOIN_TYPE_FULL:
      return pairs + (rightRows > 0 ? 0 : leftRows) + (leftRows > 0 ? 0 : rightRows);
    default:
      return pairs;
  }
}

static int32_t thetaEmitCountBlock(SThetaJoinInfo* pInfo, SSDataBlock** ppResult) {
  SSDataBlock* pBlk = pInfo->pCountBlk;
  if (NULL == pBlk) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }
  int32_t      numCols = taosArrayGetSize(pBlk->pDataBlock);
  if (pInfo->countSlotId < 0 || pInfo->countSlotId >= numCols) {
    return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
  }

  blockDataCleanup(pBlk);
  for (int32_t i = 0; i < numCols; ++i) {
    SColumnInfoData* pCol = taosArrayGet(pBlk->pDataBlock, i);
    colDataSetNItemsNull(pCol, 0, 1);
  }

  SColumnInfoData* pCnt = taosArrayGet(pBlk->pDataBlock, pInfo->countSlotId);
  int64_t          cnt = pInfo->countRows;
  int32_t          code = colDataSetVal(pCnt, 0, (const char*)&cnt, false);
  if (code) {
    return code;
  }

  pBlk->info.rows = 1;
  pBlk->info.id.blockId = pInfo->outBlkId;
  pBlk->info.dataLoad = 1;
  *ppResult = pBlk;
  return TSDB_CODE_SUCCESS;
}

static int32_t thetaJoinCountNext(SOperatorInfo* pOperator, SSDataBlock** ppResult) {
  SThetaJoinInfo* pInfo = pOperator->info;
  *ppResult = NULL;
  if (isTaskKilled(pOperator->pTaskInfo)) {
    return pOperator->pTaskInfo->code;
  }
  if (pOperator->status == OP_EXEC_DONE) {
    return TSDB_CODE_SUCCESS;
  }

  if (pInfo->countRowOnly) {
    // No predicate reads the joined row: the two input cardinalities fully determine the count.
    int32_t code = thetaCountInput(pOperator, pInfo, 0);
    if (code) {
      return code;
    }
    code = thetaCountInput(pOperator, pInfo, 1);
    if (code) {
      return code;
    }
    pInfo->loaded = true;
    pInfo->countRows = thetaClosedFormCount(pInfo);
    code = thetaEmitCountBlock(pInfo, ppResult);
    if (code) {
      return code;
    }
    setOperatorCompleted(pOperator);
    return TSDB_CODE_SUCCESS;
  }

  if (!pInfo->loaded) {
    int32_t code = thetaLoadInput(pOperator, pInfo, 0);
    if (code) {
      return code;
    }
    code = thetaLoadInput(pOperator, pInfo, 1);
    if (code) {
      return code;
    }
    for (int32_t side = 0; side < 2; ++side) {
      for (int32_t i = 0; i < taosArrayGetSize(pInfo->pBlocks[side]); ++i) {
        int32_t rows = (*(SSDataBlock**)taosArrayGet(pInfo->pBlocks[side], i))->info.rows;
        if (rows > INT32_MAX - pInfo->totalRows[side]) {
          return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        }
        pInfo->totalRows[side] += rows;
      }
      pInfo->matched[side] = taosMemoryCalloc(pInfo->totalRows[side], sizeof(bool));
      if (pInfo->totalRows[side] > 0 && NULL == pInfo->matched[side]) {
        return terrno;
      }
    }
    code = thetaPrepareSortWindow(pInfo, pOperator->pTaskInfo);
    if (code) {
      return code;
    }
    pInfo->loaded = true;
    if (0 == pInfo->totalRows[0] || 0 == pInfo->totalRows[1]) {
      pInfo->done = true;
    }
  }

  /*
   * Fast count: a conjunction of plain cross-input comparisons is counted directly over the
   * input blocks. The generic path below would materialise every candidate pair and filter it,
   * which costs a row copy per pair. Floating-point sort-window joins keep the generic path so
   * the tolerance comparison of the filter and the sort key stay authoritative.
   */
  if (pInfo->fastCountValid && !pInfo->hasFloatSortKeys && thetaFastJoinTypeOk(pInfo) &&
      NULL == pInfo->pFinFilter) {
    int64_t pairs = thetaFastCountPairs(pInfo, pInfo->matched[0], pInfo->matched[1]);
    if (pairs < 0) {
      return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
    }
    pInfo->countRows = thetaFastFinalCount(pInfo, pairs);
    pInfo->done = true;
    int32_t code = thetaEmitCountBlock(pInfo, ppResult);
    if (code) {
      return code;
    }
    setOperatorCompleted(pOperator);
    return TSDB_CODE_SUCCESS;
  }

  while (!pInfo->done) {
    if (isTaskKilled(pOperator->pTaskInfo)) {
      return pOperator->pTaskInfo->code;
    }
    int32_t code =
        pInfo->useSortWindow ? thetaBuildSortBatch(pInfo, pOperator->pTaskInfo) : thetaBuildBatch(pInfo);
    if (code) {
      return code;
    }
    if (pInfo->pCandidates->info.rows > 0 && pInfo->pOnFilter) {
      code = doFilter(pInfo->pCandidates, pInfo->pOnFilter, NULL, NULL);
      if (code) {
        return code;
      }
    }
    if (pInfo->pCandidates->info.rows > 0) {
      for (int32_t side = 0; side < 2; ++side) {
        if (pInfo->lastRow[side] < 0 || pInfo->lastRow[side] >= pInfo->totalRows[side]) {
          return TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
        }
      }
      bool leftAlreadyMatched = pInfo->matched[0][pInfo->lastRow[0]];
      bool rightAlreadyMatched = pInfo->matched[1][pInfo->lastRow[1]];

      pInfo->matched[0][pInfo->lastRow[0]] = true;
      pInfo->matched[1][pInfo->lastRow[1]] = true;
      if (pInfo->pFinFilter) {
        code = doFilter(pInfo->pCandidates, pInfo->pFinFilter, NULL, NULL);
        if (code) {
          return code;
        }
      }
      if (pInfo->pCandidates->info.rows > 0) {
        if ((JOIN_STYPE_SEMI == pInfo->subType &&
             ((JOIN_TYPE_LEFT == pInfo->joinType && leftAlreadyMatched) ||
              (JOIN_TYPE_RIGHT == pInfo->joinType && rightAlreadyMatched))) ||
            JOIN_STYPE_ANTI == pInfo->subType) {
          blockDataCleanup(pInfo->pCandidates);
          continue;
        }
        pInfo->countRows += 1;
        blockDataCleanup(pInfo->pCandidates);
        continue;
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
      if (isTaskKilled(pOperator->pTaskInfo)) {
        return pOperator->pTaskInfo->code;
      }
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
      if (!emit) {
        continue;
      }
      int32_t code = thetaAppendUnmatchedAt(pInfo, side, pSrcBlock, srcRow);
      if (code) {
        return code;
      }
      if (pInfo->pFinFilter) {
        code = doFilter(pInfo->pCandidates, pInfo->pFinFilter, NULL, NULL);
        if (code) {
          return code;
        }
      }
      if (pInfo->pCandidates->info.rows > 0) {
        pInfo->countRows += 1;
        blockDataCleanup(pInfo->pCandidates);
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

  int32_t code = thetaEmitCountBlock(pInfo, ppResult);
  if (code) {
    return code;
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
  blockDataCleanup(pInfo->pCountBlk);
  pInfo->countRows = 0;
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
  blockDataDestroy(pInfo->pCountBlk);
  nodesDestroyList(pInfo->pTargets);
  taosMemoryFreeClear(pInfo->pCrossOut);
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
  pInfo->countOnly = pJoinNode->countOnly;
  pInfo->countRowOnly = pInfo->countOnly && pJoinNode->pFullOnCond == NULL && pJoinNode->node.pConditions == NULL;
  if (pInfo->countOnly) {
    if (NULL == pJoinNode->node.pOutputDataBlockDesc) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _error;
    }
    pInfo->outBlkId = pJoinNode->node.pOutputDataBlockDesc->dataBlockId;
    pInfo->countSlotId = pJoinNode->countSlotId;
    int32_t numCols = (int32_t)LIST_LENGTH(pJoinNode->node.pOutputDataBlockDesc->pSlots);
    if (pInfo->countSlotId < 0 || pInfo->countSlotId >= numCols) {
      code = TSDB_CODE_QRY_EXECUTOR_INTERNAL_ERROR;
      goto _error;
    }
    pInfo->pCountBlk = createDataBlockFromDescNode(pJoinNode->node.pOutputDataBlockDesc);
    if (NULL == pInfo->pCountBlk) {
      code = terrno;
      goto _error;
    }
    code = blockDataEnsureCapacity(pInfo->pCountBlk, 1);
    if (code) goto _error;
  }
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
  if (pInfo->countOnly && !pInfo->countRowOnly && NULL == pJoinNode->node.pConditions &&
      !pInfo->hasFloatSortKeys) {
    pInfo->fastCmpNum = 0;
    pInfo->fastCountValid = thetaFastBuildCond(pInfo, pJoinNode->pFullOnCond);
  }
  if (!pInfo->countRowOnly) {
    // The process block holds the candidate pair for the ON/final filters; the pure count path
    // never builds it.
    pInfo->pCandidates = createDataBlockFromDescNode(pJoinNode->node.pOutputDataBlockDesc);
    if (NULL == pInfo->pCandidates) { code = terrno; goto _error; }
    code = blockDataEnsureCapacity(pInfo->pCandidates, THETA_JOIN_BLOCK_ROWS);
    if (code) goto _error;
  }
  code = filterInitFromNode(pJoinNode->pFullOnCond, &pInfo->pOnFilter, 0, pTaskInfo->pStreamRuntimeInfo);
  if (code) goto _error;
  filterSetExecContext(pInfo->pOnFilter, pTaskInfo, isTaskKilled);
  code = filterInitFromNode(pJoinNode->node.pConditions, &pInfo->pFinFilter, 0, pTaskInfo->pStreamRuntimeInfo);
  if (code) goto _error;
  filterSetExecContext(pInfo->pFinFilter, pTaskInfo, isTaskKilled);
  bool innerNoSub = JOIN_TYPE_INNER == pInfo->joinType && JOIN_STYPE_NONE == pInfo->subType;
  pInfo->needMatched = pInfo->countOnly || !innerNoSub;
  if (!pInfo->countOnly && innerNoSub && NULL == pInfo->pOnFilter && NULL == pInfo->pFinFilter) {
    int32_t outCols = (int32_t)taosArrayGetSize(pInfo->pCandidates->pDataBlock);
    pInfo->pCrossOut = taosMemoryCalloc(outCols > 0 ? outCols : 1, sizeof(SThetaCrossOutCol));
    if (NULL == pInfo->pCrossOut) {
      code = terrno;
      goto _error;
    }
    bool ok = outCols > 0;
    pInfo->crossOutNum = outCols;
    FOREACH(pTargetNode, pInfo->pTargets) {
      const STargetNode* pTarget = (const STargetNode*)pTargetNode;
      SNode*             pExpr = pTarget->pExpr;
      if (NULL == pExpr || QUERY_NODE_COLUMN != nodeType(pExpr) || pTarget->slotId < 0 ||
          pTarget->slotId >= outCols) {
        ok = false;
        break;
      }
      const SColumnNode* pCol = (const SColumnNode*)pExpr;
      SColumnInfoData*   pDst = (SColumnInfoData*)taosArrayGet(pInfo->pCandidates->pDataBlock, pTarget->slotId);
      if (NULL == pDst || IS_VAR_DATA_TYPE(pDst->info.type) ||
          !(pDst->info.bytes == 1 || pDst->info.bytes == 2 || pDst->info.bytes == 4 || pDst->info.bytes == 8 ||
            pDst->info.bytes == 16)) {
        ok = false;
        break;
      }
      SThetaCrossOutCol* pOut = &pInfo->pCrossOut[pTarget->slotId];
      pOut->dstSlot = pTarget->slotId;
      pOut->srcSlot = pCol->slotId;
      pOut->side = (pCol->dataBlockId == pInfo->inputBlockId[0]) ? 0 : 1;
      // The source type must match the output column width; otherwise a raw memcpy would be wrong.
      if ((pCol->dataBlockId != pInfo->inputBlockId[0] && pCol->dataBlockId != pInfo->inputBlockId[1]) ||
          pCol->node.resType.type != pDst->info.type || pCol->node.resType.bytes != pDst->info.bytes) {
        ok = false;
        break;
      }
    }
    if (ok) {
      int32_t seen[64] = {0};
      if (outCols > (int32_t)(sizeof(seen) / sizeof(seen[0]))) {
        ok = false;
      } else {
        for (int32_t s = 0; s < outCols; ++s) {
          seen[pInfo->pCrossOut[s].dstSlot] = 1;
        }
        for (int32_t s = 0; s < outCols; ++s) {
          if (!seen[s]) {
            ok = false;
            break;
          }
        }
      }
    }
    pInfo->crossFast = ok;
  }
  setOperatorInfo(pOperator, "ThetaJoinOperator", QUERY_NODE_PHYSICAL_PLAN_THETA_JOIN, false, OP_NOT_OPENED, pInfo,
                  pTaskInfo);
  code = appendDownstream(pOperator, pDownstream, numOfDownstream);
  if (code) goto _error;
  pOperator->fpSet = createOperatorFpSet(optrDummyOpenFn, thetaJoinNext, NULL, thetaDestroy, optrDefaultBufFn, NULL,
                                         optrDefaultGetNextExtFn, NULL);
  setOperatorResetStateFn(pOperator, resetThetaJoinOperState);
  // thetaJoinNext refills pCandidates in place (blockDataCleanup at the top), so a handed-off
  // block needs a replacement rather than a detach.
  if (pInfo->countOnly) {
    optrRegisterResField(pOperator, &pInfo->pCountBlk);
  } else {
    optrRegisterResField(pOperator, &pInfo->pCandidates);
  }
  *pOptrInfo = pOperator;
  return TSDB_CODE_SUCCESS;

_error:
  thetaDestroy(pInfo);
  destroyOperatorAndDownstreams(pOperator, pDownstream, numOfDownstream);
  pTaskInfo->code = code;
  return code;
}

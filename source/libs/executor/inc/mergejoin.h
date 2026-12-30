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

#ifndef TDENGINE_MERGEJOIN_H
#define TDENGINE_MERGEJOIN_H

#include "executorInt.h"

#ifdef __cplusplus
extern "C" {
#endif

#if 0
#define MJOIN_DEFAULT_BLK_ROWS_NUM 3 //4096
#define MJOIN_HJOIN_CART_THRESHOLD 10
#define MJOIN_BLK_SIZE_LIMIT 0 //10485760
#define MJOIN_ROW_BITMAP_SIZE (2 * 1048576)
#else
#define MJOIN_DEFAULT_BLK_ROWS_NUM 4096
#define MJOIN_HJOIN_CART_THRESHOLD 16
#define MJOIN_BLK_SIZE_LIMIT 10485760
#define MJOIN_ROW_BITMAP_SIZE (2 * 1048576)
#endif
#define MJOIN_SEMI_ANTI_BLK_ROWS_NUM 64
#define MJOIN_BLK_THRESHOLD_RATIO 0.9

struct SMJoinOperatorInfo;

typedef enum EJoinTableType {
  E_JOIN_TB_BUILD = 1,
  E_JOIN_TB_PROBE
} EJoinTableType;

typedef enum EPrimExprType {
  E_PRIM_TIMETRUNCATE = 1,
  E_PRIM_VALUE,
  E_PRIM_TIMESTAMP_SCALE,
  E_PRIM_SCALAR
} EPrimExprType;


#define MJOIN_TBTYPE(_type) (E_JOIN_TB_BUILD == (_type) ? "BUILD" : "PROBE")
#define IS_FULL_OUTER_JOIN(_jtype, _stype) ((_jtype) == JOIN_TYPE_FULL && (_stype) == JOIN_STYPE_OUTER)

typedef struct SMJoinRowPos {
  SSDataBlock* pBlk;
  int32_t      pos;
} SMJoinRowPos;

typedef struct SMJoinColMap {
  int32_t  srcSlot;
  int32_t  dstSlot;
  bool     vardata;
  int32_t  bytes;
} SMJoinColMap;

typedef struct SMJoinColInfo {
  int32_t  srcSlot;
  int32_t  dstSlot;
  bool     jsonData;
  bool     vardata;
  bool     timestampKey;
  int32_t* offset;
  int32_t  bytes;
  char*    data;
  char*    bitMap;
  SColumnInfoData* colData;  
} SMJoinColInfo;

typedef struct SMJoinHashGrpRows {
  int32_t      rowBitmapOffset;
  int32_t      rowMatchNum;
  bool         allRowsMatch;
  bool         allRowsNMatch;
  SArray*      pRows;
} SMJoinHashGrpRows;


typedef struct SMJoinNMatchCtx {
  void*   pGrp;
  int32_t iter;
  int32_t bitIdx;
  int32_t rowIdx;
  int32_t grpIdx;
} SMJoinNMatchCtx;

// for now timetruncate and timestamp_scale
typedef struct SMJoinPrimExprCtx {
  EPrimExprType type;

  // FOR TIMETRUNCATE
  int64_t       truncateUnit;
  int64_t       timezoneUnit; /* fixed offset like "+0800" */
  timezone_t    tz;           /* DST-aware IANA handle, NULL  ->  fixed offset */
  int8_t        fdow;         /* firstDayOfWeek 0-6, for week trunc alignment */
  int32_t       precision;
  int32_t       targetSlotId;

  // FOR VALUE
  int64_t       constTs;

  // FOR TIMESTAMP_SCALE
  int8_t        targetPrec;
} SMJoinPrimExprCtx;

typedef struct SMJoinTableCtx {
  EJoinTableType     type;
  int32_t            downStreamIdx;
  SOperatorInfo*     downStream;
  bool               dsInitDone;
  bool               dsFetchDone;
  SNode*             primExpr;
  SMJoinPrimExprCtx  primCtx;
  SExprSupp          primExprSupp;
  SExecTaskInfo*     taskInfo;

  int64_t            blkId;
  SQueryStat         inputStat;

  uint64_t           lastInGid;
  SSDataBlock*       remainInBlk;

  SMJoinColMap*      primCol;
  char*              primData;

  int32_t            finNum;
  SMJoinColMap*      finCols;
  
  int32_t            keyNum;
  int32_t            keyNullSize;
  SMJoinColInfo*     keyCols;
  char*              keyBuf;
  size_t             keyBufCap;
  bool               hasTimestampKeys;
  char*              keyData;

  bool               newBlk;
  SSDataBlock*       blk;
  int32_t            blkRowIdx;

  // merge join

  // Pure count mode: row appends only advance info.rows (no column data is written).
  bool               countRowOnly;

  int64_t            grpTotalRows;
  int32_t            grpIdx;
  bool               noKeepEqGrpRows;
  bool               multiEqGrpRows;
  int64_t            eqRowLimit;
  int64_t            eqRowNum;
  SArray*            eqGrps;
  SArray*            createdBlks;

  // hash join

  int32_t            grpArrayIdx;
  SArray*            pGrpArrays;

  bool               multiRowsGrp;
  int32_t            grpRowIdx;
  SArray*            pHashCurGrp;
  SMJoinHashGrpRows* pHashGrpRows;
  SSHashObj*         pGrpHash;  

  int64_t            rowBitmapSize;
  int64_t            rowBitmapOffset;
  char*              pRowBitmap;
  
  SMJoinNMatchCtx    nMatchCtx;
} SMJoinTableCtx;

typedef struct SMJoinMatchInfo {
  int32_t      rowBitmapOffset;
  int32_t      rowMatchNum;
  bool         allRowsNMatch;
  bool         allRowsMatch;
} SMJoinMatchInfo;

typedef struct SMJoinGrpRows {
  SSDataBlock* blk;
  int32_t      beginIdx;
  int32_t      endIdx;
  int32_t      readIdx;
  int32_t      rowBitmapOffset;
  int32_t      rowMatchNum;
  bool         allRowsNMatch;
  bool         allRowsMatch;
  bool         readMatch;
  bool         clonedBlk;
} SMJoinGrpRows;

#define MJOIN_COMMON_CTX \
  struct SMJoinOperatorInfo* pJoin; \
  bool                       ascTs; \
  bool                  grpRemains; \
  SSDataBlock*              finBlk; \
  bool                   lastEqGrp; \
  bool                lastProbeGrp; \
  bool                   seqWinGrp; \
  bool                   groupJoin; \
  int32_t             blkThreshold; \
  int64_t                    limit; \
  int64_t                   jLimit

typedef struct SMJoinCommonCtx {
  MJOIN_COMMON_CTX;
} SMJoinCommonCtx;

typedef int32_t (*joinCartFp)(void*);

typedef struct SMJoinMergeCtx {
  // KEEP IT FIRST
  struct SMJoinOperatorInfo* pJoin;
  bool                       ascTs;
  bool                  grpRemains;
  SSDataBlock*              finBlk;
  bool                   lastEqGrp;
  bool                lastProbeGrp;
  bool                   seqWinGrp;
  bool                   groupJoin;
  int32_t             blkThreshold;
  int64_t                    limit;
  int64_t                   jLimit;
  // KEEP IT FIRST
  
  bool                hashCan;
  bool                midRemains;
  bool                nmatchRemains;
  bool                lastEqTsValid;
  SSDataBlock*        midBlk;
  int64_t             lastEqTs;
  int32_t             timeScale;
  SMJoinGrpRows       probeNEqGrp;
  SMJoinGrpRows       buildNEqGrp;
  bool                hashJoin;
  joinCartFp          hashCartFp;
  joinCartFp          mergeCartFp;
} SMJoinMergeCtx;

typedef enum {
  E_CACHE_NONE = 0,
  E_CACHE_OUTBLK,
  E_CACHE_INBLK
} SMJoinCacheMode;

typedef struct SMJoinWinCache {
  int32_t                    pageLimit;
  int32_t                    outRowIdx;
  int32_t                    colNum;
  int32_t                    rowNum;
  int8_t                     grpIdx;
  SArray*                    grps;
  SArray*                    grpsQueue;
  SSDataBlock*               outBlk;
} SMJoinWinCache;

typedef int32_t (*joinMoveWin)(void*);

typedef struct SMJoinWinBound {
  int64_t ts;        // Bound in build-side ticks when representable.
  int8_t  overflow;  // -1 below INT64_MIN, 1 above INT64_MAX, 0 in range.
} SMJoinWinBound;

typedef struct SMJoinWindowCtx {
  // KEEP IT FIRST
  struct SMJoinOperatorInfo* pJoin;
  bool                       ascTs;
  bool                  grpRemains;
  SSDataBlock*              finBlk;
  bool                   lastEqGrp;
  bool                lastProbeGrp;
  bool                   seqWinGrp;
  bool                   groupJoin;
  int32_t             blkThreshold;
  int64_t                    limit;
  int64_t                   jLimit;
  // KEEP IT FIRST
  
  int32_t                    asofOpType;
  // Signed fine-to-coarse ratio. Negative when build is coarser.
  int32_t                    asofScale;
  // Last equality match in native build-side ticks.
  int64_t                    lastBuildTs;
  int64_t                    winBeginOffset;
  int64_t                    winEndOffset;
  bool                       lowerRowsAcq;
  bool                       eqRowsAcq;
  bool                       greaterRowsAcq;
  bool                       forwardRowsAcq;

  int64_t                    offsetTicksPerSecond;
  // Number of offset ticks per build-side tick.
  int64_t                    buildScale;
  SMJoinWinBound             winBegin;
  SMJoinWinBound             winEnd;
  bool                       hasWindow;
  joinMoveWin                moveWinBeginFp;
  joinMoveWin                moveWinEndFp;
  bool                       eqPostDone;
  bool                       lastAsofEqTsValid;
  int64_t                    lastTs;
  SMJoinGrpRows              probeGrp;
  SMJoinGrpRows              buildGrp;
  SMJoinWinCache             cache;
} SMJoinWindowCtx;


typedef struct SMJoinFlowFlags {
  bool mergeJoin;
  bool windowJoin;
  bool preFilter;
  bool retrieveAfterBuildDone;
} SMJoinFlowFlags;

typedef struct SMJoinCtx {
  SMJoinFlowFlags* pFlags;
  bool             mergeCtxInUse;
  union {
    SMJoinMergeCtx  mergeCtx;
    SMJoinWindowCtx windowCtx;
  };

} SMJoinCtx;

typedef struct SMJoinExecInfo {
  int64_t buildBlkNum;
  int64_t buildBlkRows;
  int64_t probeBlkNum;
  int64_t probeBlkRows;
  int64_t resRows;
  int64_t expectRows;
} SMJoinExecInfo;


typedef SSDataBlock* (*joinImplFp)(SOperatorInfo*);
typedef SSDataBlock* (*joinRetrieveFp)(struct SMJoinOperatorInfo*, SMJoinTableCtx*);
typedef void (*joinResetFp)(struct SMJoinOperatorInfo*);


typedef struct SMJoinOperatorInfo {
  SOperatorInfo*    pOperator;
  int32_t           joinType;
  int32_t           subType;
  int32_t           inputTsOrder;
  int32_t           errCode;  
  int64_t           outGrpId;
  uint64_t          outBlkId;
  SMJoinTableCtx    tbs[2];
  SMJoinTableCtx*   build;
  SMJoinTableCtx*   probe;
  SFilterInfo*      pFPreFilter;
  SFilterInfo*      pPreFilter;
  SFilterInfo*      pFinFilter;
  joinImplFp        joinFp;
  joinRetrieveFp    retrieveFp;
  joinResetFp       grpResetFp;
  SMJoinCtx         ctx;
  SMJoinExecInfo    execInfo;
#if defined(BUILD_TEST)
  bool              testMatchSelected;
#endif
  // Count-only join: publish one BIGINT row holding the joined row count.
  bool              countOnly;
  bool              countRowOnly;
  bool              keyOnlyInner;
  int16_t           countSlotId;
  int64_t           countRows;
  SSDataBlock*      pCountBlk;
} SMJoinOperatorInfo;

#define MJOIN_DS_REQ_INIT(_pOp) ((_pOp)->pOperatorGetParam && ((SSortMergeJoinOperatorParam*)(_pOp)->pOperatorGetParam->value)->initDownstream)
#define MJOIN_DS_NEED_INIT(_pOp, _tbctx) (MJOIN_DS_REQ_INIT(_pOp) && (!(_tbctx)->dsInitDone))
#define MJOIN_TB_LOW_BLK(_tbctx) ((_tbctx)->blkNum <= 0 || ((_tbctx)->blkNum == 1 && (_tbctx)->pHeadBlk->cloned))

#define REACH_HJOIN_THRESHOLD(_prb, _bld) ((_bld)->grpTotalRows >= MJOIN_HJOIN_CART_THRESHOLD)

#define SET_SAME_TS_GRP_HJOIN(_pair, _octx) ((_pair)->hashJoin = (_octx)->hashCan && REACH_HJOIN_THRESHOLD(_pair))

// A negative scale means the build side is coarser.
static FORCE_INLINE int32_t mJoinCompareTime(int64_t probe, int64_t build,
                                             int32_t scale) {
  if (scale == 1) return (probe > build) - (probe < build);

  int64_t fine = scale > 0 ? build : probe;
  int64_t coarse = scale > 0 ? probe : build;
  int32_t ratio = scale > 0 ? scale : -scale;
  int64_t quotient = fine / ratio;
  int32_t cmp = (coarse > quotient) - (coarse < quotient);
  if (cmp == 0) {
    // A sub-tick timestamp sorts between coarse keys and cannot match.
    int64_t rem = fine % ratio;
    cmp = (rem < 0) - (rem > 0);
  }
  return scale > 0 ? cmp : -cmp;
}

static FORCE_INLINE int32_t mJoinCompareInOrder(const SMJoinMergeCtx* pCtx,
                                                int64_t probe, int64_t build) {
  int32_t cmp = mJoinCompareTime(probe, build, pCtx->timeScale);
  return pCtx->ascTs ? cmp : -cmp;
}

#define MJOIN_PRIM_EXPR_GOT(_pJoin) ((_pJoin)->probe->primCtx.type > 0 || (_pJoin)->build->primCtx.type > 0)

#define GRP_REMAIN_ROWS(_grp) ((_grp)->endIdx - (_grp)->readIdx + 1)
#define GRP_DONE(_grp) ((_grp)->readIdx > (_grp)->endIdx)

#define MJOIN_PROBE_TB_ROWS_DONE(_tb) ((_tb)->blkRowIdx >= (_tb)->blk->info.rows)
#define FJOIN_PROBE_TB_ROWS_DONE(_tb) ((NULL == (_tb)->blk) || ((_tb)->blkRowIdx >= (_tb)->blk->info.rows))
#define MJOIN_BUILD_TB_ROWS_DONE(_tb) ((NULL == (_tb)->blk) || ((_tb)->blkRowIdx >= (_tb)->blk->info.rows))
#define MJOIN_TB_GRP_ROWS_DONE(_tb, _grpJoin) ((_tb)->dsFetchDone || ((_grpJoin) && NULL == (_tb)->blk && NULL != (_tb)->remainInBlk))

#define BLK_IS_FULL(_blk) ((_blk)->info.rows == (_blk)->info.capacity)

#define MJOIN_ROW_BITMAP_SET(_b, _base, _idx) (!BMIsNull((_b + _base), _idx))
#define MJOIN_SET_ROW_BITMAP(_b, _base, _idx) colDataClearNull_f((_b + _base), _idx)

#define ASOF_EQ_ROW_INCLUDED(_op) (OP_TYPE_GREATER_EQUAL == (_op) || OP_TYPE_LOWER_EQUAL == (_op) || OP_TYPE_EQUAL == (_op))
#define ASOF_LOWER_ROW_INCLUDED(_op) (OP_TYPE_GREATER_EQUAL == (_op) || OP_TYPE_GREATER_THAN == (_op))
#define ASOF_GREATER_ROW_INCLUDED(_op) (OP_TYPE_LOWER_EQUAL == (_op) || OP_TYPE_LOWER_THAN == (_op))
#define WIN_ONLY_EQ_ROW_INCLUDED(_soff, _eoff) (0 == ((SValueNode*)(_soff))->datum.i && 0 == ((SValueNode*)(_eoff))->datum.i)

#define MJOIN_PUSH_BLK_TO_CACHE(_cache, _blk)                                   \
  do {                                                                          \
    SMJoinGrpRows* pGrp = (SMJoinGrpRows*)taosArrayReserve((_cache)->grps, 1);   \
    (_cache)->rowNum += (_blk)->info.rows;                                       \
    pGrp->blk = (_blk);                                                         \
    pGrp->beginIdx = 0;                                        \
    pGrp->endIdx = (_blk)->info.rows - 1;                       \
  } while (0)

#define MJOIN_RESTORE_TB_BLK(_cache, _tb)                                         \
  do {                                                                          \
    SMJoinGrpRows* pGrp = taosArrayGet((_cache)->grps, 0);              \
    if (NULL != pGrp) {         \
      (_tb)->blk = pGrp->blk;    \
      (_tb)->blkRowIdx = pGrp->beginIdx;                      \
    } else {                                                                    \
      (_tb)->blk = NULL;    \
      (_tb)->blkRowIdx = 0;                    \
    }                                                                           \
  } while (0)

#define MJOIN_SAVE_TB_BLK(_cache, _tb)                                         \
  do {                                                                          \
    SMJoinGrpRows* pGrp = taosArrayGet((_cache)->grps, 0);              \
    if (NULL != pGrp) {                                               \
      pGrp->beginIdx = (_tb)->blkRowIdx;                              \
      pGrp->readIdx = pGrp->beginIdx;                                       \
    }                                                                   \
  } while (0)  

#define MJOIN_POP_TB_BLK(_cache)                                           \
  do {                                                                          \
    SMJoinGrpRows* pGrp = taosArrayGet((_cache)->grps, 0);              \
    if (NULL != pGrp) {         \
      if (pGrp->blk == (_cache)->outBlk) {                                              \
        blockDataCleanup(pGrp->blk);                                 \
      }                                                               \
      taosArrayPopFrontBatch((_cache)->grps, 1);                    \
    }                                                               \
  } while (0)

#define MJOIN_GET_TB_COL_TS(_col, _ts, _tb)                                     \
  do {                                                                          \
    if (NULL != (_tb)->blk && (_tb)->blkRowIdx < (_tb)->blk->info.rows) {       \
      (_col) = taosArrayGet((_tb)->blk->pDataBlock, (_tb)->primCtx.targetSlotId);   \
      (_ts) = *((int64_t*)(_col)->pData + (_tb)->blkRowIdx);                    \
    } else {                                                                    \
      (_ts) = INT64_MAX;                                                        \
    }                                                                           \
  } while (0)

#define MJOIN_GET_TB_CUR_TS(_col, _ts, _tb)                                     \
    do {                                                                        \
      (_ts) = *((int64_t*)(_col)->pData + (_tb)->blkRowIdx);                    \
    } while (0)


#define MJ_ERR_RET(c)                 \
  do {                                \
    int32_t _code = (c);              \
    if (_code != TSDB_CODE_SUCCESS) { \
      terrno = _code;                 \
      return _code;                   \
    }                                 \
  } while (0)

#define MJ_ERR_JRET(c)               \
  do {                               \
    code = (c);                      \
    if (code != TSDB_CODE_SUCCESS) { \
      terrno = code;                 \
      goto _return;                  \
    }                                \
  } while (0)

#define MJ_RET(c)                     \
  do {                                \
    int32_t _code = c;                \
    if (_code != TSDB_CODE_SUCCESS) { \
      terrno = _code;                 \
    }                                 \
    return _code;                     \
  } while (0)



void mJoinDestroyMergeCtx(SMJoinOperatorInfo* pJoin);
void mJoinDestroyWindowCtx(SMJoinOperatorInfo* pJoin);
int32_t mJoinInitWindowCtx(SMJoinOperatorInfo* pJoin, SSortMergeJoinPhysiNode* pJoinNode);
int32_t mJoinInitMergeCtx(SMJoinOperatorInfo* pJoin, SSortMergeJoinPhysiNode* pJoinNode);
void mWinJoinResetWindowCache(SMJoinWindowCtx* pCtx, SMJoinWinCache* pCache);
SSDataBlock* mInnerJoinDo(struct SOperatorInfo* pOperator);
SSDataBlock* mLeftJoinDo(struct SOperatorInfo* pOperator);
SSDataBlock* mFullJoinDo(struct SOperatorInfo* pOperator);
SSDataBlock* mSemiJoinDo(struct SOperatorInfo* pOperator);
SSDataBlock* mAntiJoinDo(struct SOperatorInfo* pOperator);
SSDataBlock* mWinJoinDo(struct SOperatorInfo* pOperator);
void mJoinResetGroupTableCtx(SMJoinTableCtx* pCtx);
void mJoinResetTableCtx(SMJoinTableCtx* pCtx);
void mLeftJoinGroupReset(SMJoinOperatorInfo* pJoin);
void mWinJoinGroupReset(SMJoinOperatorInfo* pJoin);
bool mJoinRetrieveBlk(SMJoinOperatorInfo* pJoin, int32_t* pIdx, SSDataBlock** ppBlk, SMJoinTableCtx* pTb);
void mJoinSetDone(SOperatorInfo* pOperator);
bool mJoinIsDone(SOperatorInfo* pOperator);
int32_t mJoinCopyKeyColsDataToBuf(SMJoinTableCtx* pTable, int32_t rowIdx, size_t *pBufLen, bool* pNullKey);
int32_t mJoinRetrieveEqGrpRows(SMJoinOperatorInfo* pJoin, SMJoinTableCtx* pTable, int64_t timestamp);
int32_t mJoinCreateFullBuildTbHash(SMJoinOperatorInfo* pJoin, SMJoinTableCtx* pTable);
int32_t mJoinCreateBuildTbHash(SMJoinOperatorInfo* pJoin, SMJoinTableCtx* pTable);
int32_t mJoinSetKeyColsData(SSDataBlock* pBlock, SMJoinTableCtx* pTable);
int32_t mJoinProcessEqualGrp(SMJoinMergeCtx* pCtx, int64_t probeTs,
                             int64_t buildTs, bool lastBuildGrp);
int32_t mJoinHashGrpCart(SSDataBlock* pBlk, SMJoinGrpRows* probeGrp, bool append, SMJoinTableCtx* probe, SMJoinTableCtx* build, bool* cont);
int32_t mJoinMergeGrpCart(SMJoinOperatorInfo* pJoin, SSDataBlock* pRes, bool append, SMJoinGrpRows* pFirst, SMJoinGrpRows* pSecond);
int32_t mJoinHandleMidRemains(SMJoinMergeCtx* pCtx);
int32_t mJoinNonEqGrpCart(SMJoinOperatorInfo* pJoin, SSDataBlock* pRes, bool append, SMJoinGrpRows* pGrp, bool probeGrp);
int32_t mJoinNonEqCart(SMJoinCommonCtx* pCtx, SMJoinGrpRows* pGrp, bool probeGrp, bool singleProbeRow);
int32_t mJoinCopyMergeMidBlk(SMJoinMergeCtx* pCtx, SSDataBlock** ppMid, SSDataBlock** ppFin);
int32_t mJoinFilterAndMarkRows(SSDataBlock* pBlock, SFilterInfo* pFilterInfo, SMJoinTableCtx* build,
                               int32_t startGrpIdx, int32_t startRowIdx, SExecTaskInfo* pTaskInfo);
int32_t mJoinFilterAndMarkHashRows(SSDataBlock* pBlock, SFilterInfo* pFilterInfo, SMJoinTableCtx* build,
                                   int32_t startRowIdx, SExecTaskInfo* pTaskInfo);
int32_t mJoinGetRowBitmapOffset(SMJoinTableCtx* pTable, int32_t rowNum, int32_t *rowBitmapOffset);
int32_t mJoinProcessLowerGrp(SMJoinMergeCtx* pCtx, SMJoinTableCtx* pTb, SColumnInfoData* pCol,  int64_t* probeTs, int64_t* buildTs);
int32_t mJoinProcessGreaterGrp(SMJoinMergeCtx* pCtx, SMJoinTableCtx* pTb, SColumnInfoData* pCol,  int64_t* probeTs, int64_t* buildTs);
int32_t mJoinFilterAndKeepSingleRow(SSDataBlock* pBlock, SFilterInfo* pFilterInfo, SExecTaskInfo* pTaskInfo);
int32_t mJoinFilterAndNoKeepRows(SSDataBlock* pBlock, SFilterInfo* pFilterInfo, SExecTaskInfo* pTaskInfo);
int32_t mJoinBuildEqGrp(SMJoinTableCtx* pTable, int64_t timestamp, bool* wholeBlk, SMJoinGrpRows* pGrp);


#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_MERGEJOIN_H

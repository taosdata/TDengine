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

#ifndef TDENGINE_TSORT_H
#define TDENGINE_TSORT_H

#ifdef __cplusplus
extern "C" {
#endif

#include "os.h"
#include "tcommon.h"

enum {
  SORT_MULTISOURCE_MERGE = 0x1,
  SORT_SINGLESOURCE_SORT = 0x2,
  SORT_BLOCK_TS_MERGE = 0x3,
  SORT_MULTISOURCE_TS_MERGE = 0x4
};

typedef struct SMultiMergeSource {
  int32_t      type;
  int32_t      rowIndex;
  SSDataBlock* pBlock;
} SMultiMergeSource;

typedef struct SSortSource {
  SMultiMergeSource src;
  struct {
    SArray* pageIdList;
    int32_t pageIndex;
  };
  struct {
    void* param;
    bool  onlyRef;
  };
  int64_t fetchUs;
  int64_t fetchNum;
  const int64_t* pMergeTimestamps;
  int64_t        mergeTimestamp;
} SSortSource;

// Values of SMsortComparParam.fastKeyState.
enum {
  TSORT_FASTKEY_UNKNOWN = 0,   // shape not decided yet (retry on the next comparison)
  TSORT_FASTKEY_ENABLED = 1,   // slot/kind/order cached, typed comparison usable
  TSORT_FASTKEY_DISABLED = 2,  // shape is definitively ineligible
};

typedef struct SMsortComparParam {
  void**  pSources;
  int32_t numOfSources;
  SArray* orderInfo;  // SArray<SBlockOrderInfo>
  bool    cmpGroupId;

  int32_t sortType;
  // the following fields to speed up sorting when sortType == SORT_BLOCK_TS_MERGE
  int32_t tsSlotId;
  int32_t tsOrder;
  __compar_fn_t cmpTsFn;
  bool    tsCmpInline;  // stock timestamp comparator: use the inline typed compare
  int8_t  single64State;  // lazy single 8-byte integer/timestamp key state
  void* pPkOrder; // SBlockOrderInfo*
  // Lazy single fixed-length key fast path for the generic merge comparator:
  // the slot and comparison kind are resolved once, from the first compared
  // pair that can answer. The kind is re-validated against the current pair's
  // column type and width on every comparison; it is never cached by block
  // address, because a merge can recycle an address for a block with a
  // different shape.
  // The lazy fields are written from the comparator, so the whole param (and
  // the handle owning it) must be driven by a single thread: the executor
  // merges one handle from its task thread and never shares it.
  int32_t fastKeySlotId;
  // State machine of the lazy fast path. Every SSortHandle is created with
  // taosMemoryCalloc (tsortCreateSortHandle), so UNKNOWN is the zero value and
  // no explicit initialization is needed.
  int8_t  fastKeyState;  // TSORT_FASTKEY_* values above
  int8_t  fastKeyKind;   // typed comparison kind, 0 = none
  bool    fastKeyDesc;

  /* Lazy fixed-length multi-key fast path for the generic merge comparator.
   * The keys are cached only after the live order array passes the same
   * safety checks the single-key path performs on every comparison. */
  int8_t  fastMultiState;  // TSORT_FASTKEY_* values above
  int8_t  fastMultiCount;
  int8_t  fastMultiKinds[4];
  bool    fastMultiDescs[4];
  int32_t fastMultiSlots[4];
} SMsortComparParam;

typedef struct SSortHandle  SSortHandle;
typedef struct STupleHandle STupleHandle;

typedef int32_t (*_sort_fetch_block_fn_t)(void* param, SSDataBlock** ppBlock);
typedef int32_t (*_sort_merge_compar_fn_t)(const void* p1, const void* p2, void* param);

/**
 *
 * @param type
 * @param maxRows keep maxRows at most, if 0, pq sort will not be used
 * @param maxTupleLength max len of one tuple, for check if pq sort is applicable
 * @param sortBufSize sort memory buf size, for check if heap sort is applicable
 * @return
 */
int32_t tsortCreateSortHandle(SArray* pOrderInfo, int32_t type, int32_t pageSize, int32_t numOfPages,
                              SSDataBlock* pBlock, const char* idstr, uint64_t pqMaxRows, uint32_t pqMaxTupleLength,
                              uint32_t pqSortBufSize, SSortHandle** pHandle);

/*
 * The setters below all accept a NULL handle and become a no-op, so callers
 * that treat the sort handle as optional do not need their own guard.
 */
void tsortSetForceUsePQSort(SSortHandle* pHandle);

void tsortSetTsPkSort(SSortHandle* pHandle);

/* Trust the plan's full-key input order contract: after the first strict
 * threshold rejection the rest of the block is skipped without re-validation
 * in release builds; with trace logging enabled the suffix is re-validated so
 * a broken contract is reported instead of silently dropping rows. */
void tsortSetInputOrdered(SSortHandle* pHandle);

/**
 *
 * @param pSortHandle
 */
void tsortDestroySortHandle(SSortHandle* pSortHandle);

/**
 *
 * @param pHandle
 * @return
 */
int32_t tsortOpen(SSortHandle* pHandle);

/**
 *
 * @param pHandle
 * @return
 */
void tsortClose(SSortHandle* pHandle);

/**
 *
 * @return
 */
void tsortSetFetchRawDataFp(SSortHandle* pHandle, _sort_fetch_block_fn_t fetchFp, void (*fp)(SSDataBlock*, void*),
                            void* param);
void tsortSetFetchBlockOwned(SSortHandle* pHandle, bool owned);

/**
 *
 * @param pHandle
 * @param fp
 * @return
 */
void tsortSetComparFp(SSortHandle* pHandle, _sort_merge_compar_fn_t fp);

/**
 * 
*/
void tsortSetMergeLimit(SSortHandle* pHandle, int64_t mergeLimit);
void tsortBindGroupMergeLimitTs(SSortHandle* pHandle, int64_t* groupLimitTs);
typedef enum EMergeBlockPrune {
  MERGE_BLOCK_KEEP,
  MERGE_BLOCK_SKIP,
  MERGE_BLOCK_TRIM,
} EMergeBlockPrune;

EMergeBlockPrune tsortGetMergeBlockPrune(const SSortHandle* pHandle,
                                       const STimeWindow* pWindow,
                                       bool allowTrim);
bool tsortTrimMergeBlock(const SSortHandle* pHandle, SSDataBlock* pBlock);

/**
 *
 */
void tsortSetCompareGroupId(SSortHandle* pHandle, bool compareGroupId);

/**
 *
 * @param pHandle
 * @param pSource
 * @return success or failed
 */
int32_t tsortAddSource(SSortHandle* pSortHandle, void* pSource);

/**
 *
 * @param pHandle
 * @return
 */
int32_t tsortNextTuple(SSortHandle* pHandle, STupleHandle** pTupleHandle);

/**
 *
 * @param pHandle
 * @param colId
 * @return
 */
bool tsortIsNullVal(STupleHandle* pVHandle, int32_t colId);

/**
 *
 * @param pHandle
 * @param colId
 * @return
 */
void tsortGetValue(STupleHandle* pVHandle, int32_t colId, void** pVal);
// Expose the block and row the handle currently points at so hot callers can
// copy values directly instead of going through the per-column accessors.
// Contract: the block is owned by the sort handle and is only valid until the
// next tsortNextTuple() call; callers must not cache it across tuples. Callers
// must treat the block as possibly NULL: tsortNextTuple() only returns a
// non-NULL handle once a row is available, but a handle whose source has been
// exhausted carries an empty block internally, and the accessors below assume
// a real block.
void tsortGetTuplePos(const STupleHandle* pVHandle, const SSDataBlock** ppBlock, int32_t* pRowIndex);

/**
 *
 * @param pVHandle
 * @return
 */
void     tsortGetGroupId(STupleHandle* pVHandle, uint64_t* gid, uint64_t* baseGid);
int64_t tsortGetBlockId(STupleHandle* pVHandle);
void     tsortGetBlockInfo(STupleHandle* pVHandle, SDataBlockInfo* pInfo);

/**
 * return the SColumnInfoData of columns in the tuple
 * @param pVHandle
 * @param colId
 * @return
 */
void tsortGetColumnInfo(STupleHandle* pVHandle, int32_t colIndex, SColumnInfoData** pColInfo);

/**
 * return the number of columns in the tuple
 * @param pVHandle
 * @return
 */
size_t tsortGetColNum(STupleHandle* pVHandle);

/**
 *
 * @param pSortHandle
 * @return
 */
int32_t tsortGetSortedDataBlock(const SSortHandle* pSortHandle, SSDataBlock** pBlock);

/**
 * return the sort execution information.
 *
 * @param pHandle
 * @return
 */
SSortExecInfo tsortGetSortExecInfo(SSortHandle* pHandle);

/*
 * return the cumulative time (us) spent pulling raw data from sources via the
 * fetch callback.  For a multiway merge this is the operator's "input wait":
 * time blocked on downstream operators rather than on the merge itself.
 *
 * @param pHandle
 * @return cumulative fetch time in microseconds, 0 if pHandle is NULL
 */
int64_t tsortGetFetchRawDataTime(SSortHandle* pHandle);

/**
 * get proper sort buffer pages according to the row size
 * @param rowSize
 * @param numOfCols columns count that be put into page
 * @return
 */
int32_t getProperSortPageSize(size_t rowSize, uint32_t numOfCols);


bool tsortIsClosed(SSortHandle* pHandle);
void tsortSetClosed(SSortHandle* pHandle);

void tsortSetSingleTableMerge(SSortHandle* pHandle);
void tsortSetAbortCheckFn(SSortHandle* pHandle, bool (*checkFn)(void* param), void* param);

int32_t tsortSetSortByRowId(SSortHandle* pHandle, int32_t extRowsSize);

int32_t tsortAppendTupleToBlock(SSortHandle* pHandle, SSDataBlock* pBlock, STupleHandle* pTupleHandle);

/* Batch variant: append sorted rows directly into pBlock up to capacity. */
bool    tsortBatchAppendSupported(const SSortHandle* pHandle);
int32_t tsortAppendSortedRows(SSortHandle* pHandle, SSDataBlock* pBlock, int32_t capacity, int32_t* pRowsAdded);

/**
 * @brief comp the tuple with keyBuf, if not equal, new keys will be built in keyBuf, newLen will be stored in keyLen
 * @param [in] pSortCols cols to comp and build
 * @param [in, out] pass in the old keys, if comp not equal, new keys will be built in it.
 * @param [in, out] keyLen the old keysLen, if comp not equal, new keysLen will be stored in it.
 * @param [in] the tuple to comp with
 * @retval 0 if comp equal, 1 if not
 */
int32_t tsortCompAndBuildKeys(const SArray* pSortCols, char* keyBuf, int32_t* keyLen, const STupleHandle* pTuple);

/**
 * @brief set the merge limit reached callback. it calls mergeLimitReached param with tableUid and param
*/
void tsortSetMergeLimitReachedFp(SSortHandle* pHandle, void (*mergeLimitReached)(uint64_t tableUid, void* param),
                                 void*        param);

int32_t tsortComparBlockCell(SSDataBlock* pLeftBlock, SSDataBlock* pRightBlock, int32_t leftRowIndex,
                             int32_t rightRowIndex, void* pOrder);
#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_TSORT_H

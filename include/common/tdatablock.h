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

#ifndef _TD_COMMON_EP_H_
#define _TD_COMMON_EP_H_

#include <stdint.h>
#include "tcommon.h"
#include "tcompression.h"
#include "tmsg.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct SBlockOrderInfo {
  bool             nullFirst;
  int32_t          order;
  int32_t          slotId;
  void*            compFn;
  SColumnInfoData* pColData;
  bool             jsonQueryKey;
} SBlockOrderInfo;

#define BLOCK_VERSION_1 1
#define BLOCK_VERSION_2 2

SConstTagColumn* blockDataGetConstTagColumn(const SSDataBlock* pBlock, int32_t slotId);

#define NBIT                     (3u)
#define BitPos(_n)               ((_n) & ((1 << NBIT) - 1))
#define CharPos(r_)              ((r_) >> NBIT)
#define BMCharPos(bm_, r_)       ((bm_)[(r_) >> NBIT])
#define colDataIsNull_f(c_, r_) (((c_)->nullbitmap && (BMIsNull((c_)->nullbitmap, r_))) || (c_)->pData == NULL)
#define BMIsNull(bm_, r_) ((BMCharPos(bm_, r_) & (1u << (7u - BitPos(r_)))) == (1u << (7u - BitPos(r_))))


#define QRY_PARAM_CHECK(_o)          \
  do {                               \
    if ((_o) == NULL) {              \
      return TSDB_CODE_INVALID_PARA; \
    } else {                         \
      *(_o) = NULL;                  \
    }                                \
  } while (0)

#define colDataSetNull_f(bm_, r_)                    \
  do {                                               \
    BMCharPos(bm_, r_) |= (1u << (7u - BitPos(r_))); \
  } while (0)

#define colDataSetNull_f_s(c_, r_)                                                     \
  do {                                                                                 \
    colDataSetNull_f((c_)->nullbitmap, r_);                                            \
    (void)memset(((char*)(c_)->pData) + (c_)->info.bytes * (r_), 0, (c_)->info.bytes); \
  } while (0)

// True when a non-NULL value can be moved from pSrc to pDst with one memcpy:
// both are the same fixed-width type with the same width and scale, the source
// column carries no NULL (no bitmap bits, no NULL payload) and both buffers
// exist. A false return means "use the generic per-value path"; it never means
// the value is missing.
// The predicate is read-only and says nothing about the destination's own
// state. Clearing the destination row's NULL bit, and keeping pDst->hasNull
// consistent with the bits actually written, remain the caller's job: the flag
// may stay conservatively set after this fast path, but it must never be
// cleared while a bit is set. nullbitmap and varmeta are a union, so the
// destination must be fixed-width.
// The caller must also have sized pDst for the row it writes: this predicate
// checks buffer existence, not capacity, so the destination block has to be
// ensured with blockDataEnsureCapacity(pDst, numOfRows) before the copy. The
// fields this predicate inspects cannot stand in for that call, so a caller
// that skips it writes past the end of pDst->pData. Both current callers
// (sortoperator.c appendOneRowToDataBlock and tsort.c appendOneRowToDataBlock)
// perform the ensure first.
// The width whitelist keeps the memcpy width meaningful: a fixed-width column
// whose declared bytes is outside {1,2,4,8,16} answers false and takes the
// generic per-value path instead of copying an odd-sized value as if it were a
// regular fixed type.
// scale only carries meaning for DECIMAL; on other types it is unused but is
// still compared, which can only send such a pair down the generic path.
static inline bool colDataCanCopyFixed(const SColumnInfoData* pDst, const SColumnInfoData* pSrc) {
  return pSrc != NULL && pDst != NULL && !pSrc->hasNull && pSrc->pData != NULL && pDst->pData != NULL &&
         !IS_VAR_DATA_TYPE(pDst->info.type) && pDst->info.type == pSrc->info.type &&
         pDst->info.bytes == pSrc->info.bytes &&
         (pDst->info.bytes == 1 || pDst->info.bytes == 2 || pDst->info.bytes == 4 || pDst->info.bytes == 8 ||
          pDst->info.bytes == 16) &&
         // DECIMAL stores an unscaled integer: a different scale means a
         // different value even when type and width match.
         pDst->info.scale == pSrc->info.scale;
}

#define colDataClearNull_f(bm_, r_)                             \
  do {                                                          \
    BMCharPos(bm_, r_) &= ((char)(~(1u << (7u - BitPos(r_))))); \
  } while (0)

#define colDataIsNull_var(pColumnInfoData, row)  (pColumnInfoData->varmeta.offset[row] == -1 || pColumnInfoData->pData == NULL)
#define colDataSetNull_var(pColumnInfoData, row) (pColumnInfoData->varmeta.offset[row] = -1)

#define BitmapLen(_n) (((_n) + ((1 << NBIT) - 1)) >> NBIT)

#define colDataGetVarData(p1_, r_) ((p1_)->pData + (p1_)->varmeta.offset[(r_)])
#define colDataGetNumData(p1_, r_) ((p1_)->pData + ((r_) * (p1_)->info.bytes))
// SColumnInfoData, rowNumber
#define colDataGetData(p1_, r_) \
  ((IS_VAR_DATA_TYPE((p1_)->info.type)) ? colDataGetVarData(p1_, r_) : colDataGetNumData(p1_, r_))

#define IS_JSON_NULL(type, data) \
  ((type) == TSDB_DATA_TYPE_JSON && (*(data) == TSDB_DATA_TYPE_NULL || tTagIsJsonNull(data)))

#define GET_COL_DATA_TYPE(col) \
  { .type = (col).type, .precision = (col).precision, .bytes = (col).bytes, .scale = (col).scale }

static FORCE_INLINE bool colDataIsNull_s(const SColumnInfoData* pColumnInfoData, uint32_t row) {
  if (!pColumnInfoData->hasNull) {
    return false;
  }

  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    return colDataIsNull_var(pColumnInfoData, row);
  } else {
    if (pColumnInfoData->nullbitmap == NULL) {
      return false;
    }

    return colDataIsNull_f(pColumnInfoData, row);
  }
}

static FORCE_INLINE bool colDataIsNull_t(const SColumnInfoData* pColumnInfoData, uint32_t row, bool isVarType) {
  if (!pColumnInfoData->hasNull) return false;
  if (isVarType) {
    return colDataIsNull_var(pColumnInfoData, row);
  } else {
    return pColumnInfoData->nullbitmap ? colDataIsNull_f(pColumnInfoData, row) : false;
  }
}

static FORCE_INLINE bool colDataIsNull(const SColumnInfoData* pColumnInfoData, uint32_t totalRows, uint32_t row,
                                       SColumnDataAgg* pColAgg) {
  if (!pColumnInfoData->hasNull) {
    return false;
  }

  if (pColAgg != NULL && pColAgg->colId != -1) {
    if (pColAgg->numOfNull == totalRows) {
      return true;
    } else if (pColAgg->numOfNull == 0) {
      return false;
    }
  }

  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    return colDataIsNull_var(pColumnInfoData, row);
  } else {
    if (pColumnInfoData->nullbitmap == NULL) {
      return false;
    }

    return colDataIsNull_f(pColumnInfoData, row);
  }
}

static FORCE_INLINE void colDataSetNULL(SColumnInfoData* pColumnInfoData, uint32_t rowIndex) {
  // There is a placehold for each NULL value of binary or nchar type.
  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    colDataSetNull_var(pColumnInfoData, rowIndex);  // it is a null value of VAR type.
  } else {
    colDataSetNull_f_s(pColumnInfoData, rowIndex);
  }

  pColumnInfoData->hasNull = true;
}

static FORCE_INLINE void colDataSetNNULL(SColumnInfoData* pColumnInfoData, uint32_t start, size_t nRows) {
  if (IS_VAR_DATA_TYPE(pColumnInfoData->info.type)) {
    for (int32_t i = start; i < start + nRows; ++i) {
      colDataSetNull_var(pColumnInfoData, i);  // it is a null value of VAR type.
    }
  } else {
    for (int32_t i = start; i < start + nRows; ++i) {
      colDataSetNull_f(pColumnInfoData->nullbitmap, i);
    }
    (void)memset(pColumnInfoData->pData + start * pColumnInfoData->info.bytes, 0, pColumnInfoData->info.bytes * nRows);
  }

  pColumnInfoData->hasNull = true;
}

static FORCE_INLINE void colDataSetInt8(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, int8_t* v) {
  char* p = pColumnInfoData->pData + pColumnInfoData->info.bytes * rowIndex;
  *(int8_t*)p = *(int8_t*)v;
}

static FORCE_INLINE void colDataSetInt16(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, int16_t* v) {
  char* p = pColumnInfoData->pData + pColumnInfoData->info.bytes * rowIndex;
  *(int16_t*)p = *(int16_t*)v;
}

static FORCE_INLINE void colDataSetInt32(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, int32_t* v) {
  char* p = pColumnInfoData->pData + pColumnInfoData->info.bytes * rowIndex;
  *(int32_t*)p = *(int32_t*)v;
}

static FORCE_INLINE void colDataSetInt64(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, int64_t* v) {
  int32_t type = pColumnInfoData->info.type;
  char*   p = pColumnInfoData->pData + pColumnInfoData->info.bytes * rowIndex;
  taosSetPInt64Aligned((int64_t*)p, v);
}

static FORCE_INLINE void colDataSetFloat(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, float* v) {
  char* p = pColumnInfoData->pData + pColumnInfoData->info.bytes * rowIndex;
  taosSetPFloatAligned((float*)p, v);
}

static FORCE_INLINE void colDataSetDouble(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, double* v) {
  char* p = pColumnInfoData->pData + pColumnInfoData->info.bytes * rowIndex;
  taosSetPDoubleAligned((double*)p, v);
}

int32_t getJsonValueLen(const char* data);
int32_t compareJsonQueryKeys(const void* left, const void* right, bool nullFirst, int32_t order);

static FORCE_INLINE const void* blockJsonQueryKey(const SColumnInfoData* col, int32_t row) {
  return col->pData && !colDataIsNull_s(col, row) ? colDataGetVarData(col, row) : NULL;
}

// For the VAR_DATA_TYPE type, new data is inserted strictly according to the position of SVarColAttr.length.
// If the same row is inserted repeatedly, data holes will result.
int32_t colDataSetVal(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, const char* pData, bool isNull);
// For the VAR_DATA_TYPE type, if a row already has data before inserting it (judged by offset != -1),
// it will be inserted at the original position and the old data will be overwritten.
int32_t colDataSetValOrCover(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, const char* pData, bool isNull);
int32_t varColSetVarData(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, const char* pVarData, int32_t varDataLen,
                         bool isNull);
int32_t colDataReassignVal(SColumnInfoData* pColumnInfoData, uint32_t dstRowIdx, uint32_t srcRowIdx, const char* pData);
// Callers reserve rowIndex + numOfRows offset entries for variable-width columns.
// capacity multiplies payload reservation; zero reserves at least the written rows.
int32_t colDataSetNItems(SColumnInfoData* pColumnInfoData, uint32_t rowIndex, const char* pData, uint32_t numOfRows, uint32_t capacity,
                         bool trimValue);
// The caller must reserve offset entries through currentRow + numOfRows for variable-width columns.
int32_t doCopyNItems(struct SColumnInfoData* pColumnInfoData, int32_t currentRow, const char* pData,
                            int32_t itemLen, int32_t numOfRows, bool trimValue);                         
void    colDataSetNItemsNull(SColumnInfoData* pColumnInfoData, uint32_t currentRow, uint32_t numOfRows);
int32_t colDataCopyNItems(SColumnInfoData* pColumnInfoData, uint32_t currentRow, const char* pData, uint32_t numOfRows,
                          bool isNull);
int32_t colDataMergeCol(SColumnInfoData* pColumnInfoData, int32_t numOfRow1, int32_t* capacity,
                        const SColumnInfoData* pSource, int32_t numOfRow2);
int32_t colDataAssign(SColumnInfoData* pColumnInfoData, const SColumnInfoData* pSource, int32_t numOfRows,
                      const SDataBlockInfo* pBlockInfo);
int32_t colDataReserve(SColumnInfoData* pColumnInfoData, size_t newSize);
int32_t colDataAssignNRows(SColumnInfoData* pDst, int32_t dstIdx, const SColumnInfoData* pSrc, int32_t srcIdx,
                           int32_t numOfRows);
// Set allowShared to false when appending different values to the result.
int32_t colDataAssignNRowsExt(SColumnInfoData* pDst, int32_t dstIdx,
                              const SColumnInfoData* pSrc, int32_t srcIdx,
                              int32_t numOfRows, bool allowShared);
void    blockDataUpdateHasNull(SSDataBlock* pDataBlock);
int32_t blockDataUpdateTsWindow(SSDataBlock* pDataBlock, int32_t tsColumnIndex);
int32_t blockDataUpdatePkRange(SSDataBlock* pDataBlock, int32_t pkColumnIndex, bool asc);

// Recomputes hasNull from the column's null metadata - the offset array
// for var-length types, the null bitmap otherwise. Any decoder that loads
// that metadata from a serialized buffer must call this: the target block
// is reused across blocks, so its hasNull is whatever the previous block
// left (blockDataCleanup clears it), and a stale false makes
// colDataIsNull_s report every row as non-NULL without ever reading the
// metadata. Touches only the metadata, so it may be called before the
// payload is allocated.
void    colDataUpdateHasNull(SColumnInfoData* pColumnInfoData,
                             int32_t numOfRows);
int32_t colDataGetLength(const SColumnInfoData* pColumnInfoData, int32_t numOfRows);

int32_t colDataGetRowLength(const SColumnInfoData* pColumnInfoData, int32_t rowIdx);
void    colDataTrim(SColumnInfoData* pColumnInfoData);

size_t blockDataGetNumOfCols(const SSDataBlock* pBlock);
size_t blockDataGetNumOfRows(const SSDataBlock* pBlock);

void blockDataTransform(SSDataBlock* pDest, const SSDataBlock* pSrc);
int32_t blockDataMerge(SSDataBlock* pDest, const SSDataBlock* pSrc);
int32_t blockDataMergeNRows(SSDataBlock* pDest, const SSDataBlock* pSrc, int32_t srcIdx, int32_t numOfRows);
bool    blockDataBlobExceedLimit(const SSDataBlock* pBlock);

// A table can carry at most one BLOB column (CREATE TABLE rejects more), so the row-append
// loops only ever have to bound a single column.  Resolve it once per block instead of
// walking every column of the block for every appended row.
typedef struct SBlobColInfo {
  const SColumnInfoData* pCol;           // the BLOB column; NULL when the block has none or several
  int32_t                numOfBlobCols;  // number of BLOB columns in the block
} SBlobColInfo;

SBlobColInfo blockDataGetBlobCol(const SSDataBlock* pBlock);

// Hot path of the row-append loops: pInfo comes from blockDataGetBlobCol(), so normally only
// the accumulated payload of that one column is compared against the per-block budget.
// Leaving room for one more maximum sized value keeps the appended row safe.  When the block
// holds several BLOB columns that single column cannot bound it, so this falls back to
// blockDataBlobExceedLimit(), which walks all columns.
static inline bool blockDataBlobInfoExceedLimit(const SBlobColInfo* pInfo, const SSDataBlock* pBlock) {
  if (pInfo->numOfBlobCols > 1) {
    return blockDataBlobExceedLimit(pBlock);
  }
  return pInfo->pCol != NULL && (uint64_t)pInfo->pCol->varmeta.length + (uint64_t)TSDB_MAX_BLOB_LEN >
                                    (uint64_t)TSDB_MAX_BLOB_BYTES_PER_BLOCK;
}

bool    blockDataMergeExceedLimit(const SSDataBlock* pDest, const SSDataBlock* pSrc);
void    blockDataShrinkNRows(SSDataBlock* pBlock, int32_t numOfRows);
int32_t blockDataSplitRows(SSDataBlock* pBlock, bool hasVarCol, int32_t startIndex, int32_t* stopIndex,
                           int32_t pageSize);
int32_t blockDataToBuf(char* buf, const SSDataBlock* pBlock);
// Exact number of bytes blockDataToBuf writes for pBlock; sizing a buffer
// with anything else risks drifting from the serialized layout.
size_t blockDataGetBufSize(const SSDataBlock* pBlock);
// Reads back the compact layout blockDataToBuf writes: a row count
// followed by per-column regions packed to that row count with no slack.
// Sizes pBlock itself.
int32_t blockDataFromBuf(SSDataBlock* pBlock, const char* buf);
// Decode numOfCols blockDataToBuf columns while verifying that every read stays within capacity.
int32_t blockDataFromBufWithCapacity(SSDataBlock* pBlock, const char* buf, size_t capacity, int32_t numOfCols);
// Bounded variant for deserializing from untrusted storage (e.g. spill
// files): validates the full serialized layout against bufSize before any
// allocation or copy, returning TSDB_CODE_FILE_CORRUPTED on violations.
// bufSize must be the exact serialized length; trailing bytes are rejected.
// Schemas containing noData columns are rejected with TSDB_CODE_INVALID_PARA
// (blockDataToBuf serializes them but blockDataFromBuf skips them, so no
// consistent bounded parse exists).
int32_t blockDataFromBufBounded(SSDataBlock* pBlock, const char* buf,
                                int32_t bufSize);
// Bounded variant for a block image that occupies the leading bytes of a
// fixed-size page (external sort/group spill pages). blockDataToBuf only fills
// the head of a page and the image length is not stored in the page, so the
// image normally ends before pageSize; trailing slack is therefore accepted.
// Every field is read once, range checked against pageSize and only then used,
// so a corrupt or torn image is rejected with TSDB_CODE_FILE_CORRUPTED instead
// of driving an out-of-bounds memcpy. This is a format check on a content-stable
// page; it does not make reading a page while another thread rewrites it safe
// (see below).
//
// The caller must keep [buf, buf+pageSize) alive and its contents stable for the
// whole call: the decoder reads the image once and does not tolerate a
// concurrent writer. Freeing or recycling a spill page under a running decode is
// a use-after-free (TD-7207665826); callers must serialize page lifetime against
// decoding (e.g. by holding the task owner claim across the decode).
//
// Return codes: TSDB_CODE_INVALID_PARA for NULL pBlock/buf, pageSize <
// sizeof(uint32_t) or pageSize > INT32_MAX; TSDB_CODE_FILE_CORRUPTED for a
// corrupt/torn image; terrno on allocation failure. On a corrupt-image or
// allocation failure pBlock->info.rows is 0 and the column buffers are
// unspecified, so callers must not use the block and should propagate the
// error.
int32_t blockDataFromBufPage(SSDataBlock* pBlock, const char* buf,
                             size_t pageSize);
int32_t blockDataExtractBlock(SSDataBlock* pBlock, int32_t startIndex, int32_t rowCount, SSDataBlock** pResBlock);

// Returns the compact serialized column data size. Returns 0 for NULL blocks,
// missing column storage, or non-positive rows. Returns SIZE_MAX with terrno
// set to TSDB_CODE_INVALID_PARA for invalid reassigned records or
// TSDB_CODE_OUT_OF_BUFFER when a column length is unrepresentable or the total
// overflows.
size_t blockDataGetSize(const SSDataBlock* pBlock);
size_t blockDataGetMemorySize(const SSDataBlock* pBlock);
size_t blockDataGetRowSize(SSDataBlock* pBlock);
double blockDataGetSerialRowSize(const SSDataBlock* pBlock);
size_t blockDataGetSerialMetaSize(uint32_t numOfCols);

int32_t blockDataSort(SSDataBlock* pDataBlock, SArray* pOrderInfo);

// Opaque per-caller scratch (sort index + gather column buffers) reused across
// blockDataSortEx calls. NULL makes the call self-contained (allocate + free);
// a non-NULL *ppScratch is grown in place and stays owned by the caller, who
// must release it with blockDataSortFreeScratch() (or the request leaks).
// *ppScratch must be initialized to NULL before the first use; the callees
// read it before writing it, so an uninitialized value is used as a handle.
// Not thread-safe: one instance per sort handle / operator, never shared.
//
// The scratch keeps the column buffers it received from one block instance in
// exchange for the gathered ones, and records their row capacity. It is
// therefore bound to that block: if the block is destroyed, or its capacity is
// lowered / its column buffers replaced by someone else, free the scratch and
// let the next sort build a fresh one instead of reusing stale capacities.
typedef struct SBlockSortScratch SBlockSortScratch;
// Sorts pDataBlock in place and returns TSDB_CODE_SUCCESS or a negative error
// code. With a non-NULL ppScratch the buffers are cached across calls; passing
// NULL uses a stack scratch that is rebuilt on every call (no buffers are
// cached between calls, so it allocates each time). A single fixed-width key
// may have its conservative hasNull flag cleared when the probe proves the
// column NULL-free (see blockDataGetSortedRowsEx).
int32_t blockDataSortEx(SSDataBlock* pDataBlock, SArray* pOrderInfo, SBlockSortScratch** ppScratch);
// Releases *ppScratch (buffers and struct) and sets it to NULL. Safe to call
// with a NULL pointer or an already-freed (NULL) scratch.
void    blockDataSortFreeScratch(SBlockSortScratch** ppScratch);
/**
 * @brief count the leading rows of the block that are already in the order
 *        described by pOrderInfo.
 *
 * Return contract: the value is the number of ordered leading rows, in
 * [1, pDataBlock->info.rows] for a non-empty block (an empty block keeps its
 * historical answer of 1). A negative value is an error code (terrno holds the
 * matching error) and must never be used as a row count. A NULL block or order
 * array yields 0.
 *
 * The Ex form reuses caller-owned scratch storage (the same instance a caller
 * keeps for blockDataSortEx), so repeated calls in a hot loop allocate nothing
 * once the key cells have grown. Passing NULL is equivalent to the plain form.
 *
 * The probe may clear a sort key column's conservative hasNull flag (it
 * rewrites the flag on pDataBlock's own column when the scan proves the rows
 * NULL-free). The block and its columns are otherwise left untouched.
 */
int32_t blockDataGetSortedRows(SSDataBlock* pDataBlock, SArray* pOrderInfo);
int32_t blockDataGetSortedRowsEx(SSDataBlock* pDataBlock, SArray* pOrderInfo, SBlockSortScratch** ppScratch);
int32_t blockDataCheck(const SSDataBlock* pDataBlock);

/*
 * Verify that a block can travel on its own.
 *
 * Checks that every var-len column's offsets land inside the buffer the column owns, so that the
 * block carries everything a reader needs and nothing a reader has to interpret relative to some
 * other object. Shared payloads are fine: several rows pointing at one in-buffer value is a layout,
 * not a dangling reference, and this check accepts it.
 *
 * This is a diagnostic for the producer, not a restriction on what may be handed over. It never
 * mutates the block and is meant for test and debug builds, where a producer that builds an
 * out-of-bounds offset should fail loudly instead of handing a corrupt block to a consumer.
 */
int32_t blockDataAssertSelfContained(const SSDataBlock* pBlock);

int32_t colInfoDataEnsureCapacity(SColumnInfoData* pColumn, uint32_t numOfRows, bool clearPayload);
int32_t blockDataEnsureCapacity(SSDataBlock* pDataBlock, uint32_t numOfRows);

void    colInfoDataCleanup(SColumnInfoData* pColumn, uint32_t numOfRows);
void    colInfoDataResetFlags(SColumnInfoData* pColumn);
void    blockDataResetColFlags(SSDataBlock* pDataBlock);
void    blockDataCleanup(SSDataBlock* pDataBlock);
void    blockDataReset(SSDataBlock* pDataBlock);
void    blockDataEmpty(SSDataBlock* pDataBlock);
int32_t doEnsureCapacity(SColumnInfoData* pColumn, const SDataBlockInfo* pBlockInfo, uint32_t numOfRows,
                         bool clearPayload);

size_t blockDataGetCapacityInRow(const SSDataBlock* pBlock, size_t pageSize, int32_t extraSize);

int32_t blockDataTrimFirstRows(SSDataBlock* pBlock, size_t n);
// Same as blockDataTrimFirstRows(), but also reclaims the payload of the trimmed rows of
// variable-length columns instead of leaving it in the block for the encoder to ship.
int32_t blockDataTrimFirstRowsCompact(SSDataBlock* pBlock, size_t n);
void    blockDataKeepFirstNRows(SSDataBlock* pBlock, size_t n);

int32_t assignOneDataBlock(SSDataBlock* dst, const SSDataBlock* src);
int32_t copyDataBlock(SSDataBlock* pDst, const SSDataBlock* pSrc);

int32_t createDataBlock(SSDataBlock** pResBlock);
void    blockDataDestroy(SSDataBlock* pBlock);
void    blockDataFreeRes(SSDataBlock* pBlock);
void    blockDataFreeCols(SSDataBlock* pBlock);
int32_t createOneDataBlock(const SSDataBlock* pDataBlock, bool copyData, SSDataBlock** pResBlock);
int32_t createOneDataBlockWithColArray(const SSDataBlock* pDataBlock, SArray* pColArray, SSDataBlock** pResBlock);
int32_t createOneDataBlockWithTwoBlock(const SSDataBlock* pSrcBlock, const SSDataBlock* pTemplateBlock, SArray* pColMap,
                                       SSDataBlock** pResBlock);

int32_t blockCopyOneRow(const SSDataBlock* pDataBlock, int32_t rowIdx, SSDataBlock** pResBlock);
int32_t blockDataAppendColInfo(SSDataBlock* pBlock, SColumnInfoData* pColInfoData);

SColumnInfoData createColumnInfoData(int16_t type, int32_t bytes, int16_t colId);
int32_t         bdGetColumnInfoData(const SSDataBlock* pBlock, int32_t index, SColumnInfoData** pColInfoData);

// Returns the encoded size, or -1 with terrno set: TSDB_CODE_INVALID_PARA for
// invalid block pointers, row counts or column record bounds, and
// TSDB_CODE_OUT_OF_BUFFER when the row count exceeds the codec limit or the
// encoded size exceeds INT32_MAX. This preflight does not replace the final
// semantic checks performed by blockEncode() / blockEncodeInternal(); callers
// must still check their return values.
int32_t blockGetEncodeSize(const SSDataBlock* pBlock);
int32_t blockGetInternalEncodeSize(const SSDataBlock* pBlock);
int32_t blockEncodeInternal(const SSDataBlock* pBlock, char* data, size_t dataBuflen, int32_t numOfCols);
int32_t blockEncode(const SSDataBlock* pBlock, char* data, size_t dataLen, int32_t numOfCols);
/**
 * @warning UNSAFE, not recommended for new code: pData is NOT validated and the length fields inside it are trusted,
 * so a malformed or corrupted buffer causes out-of-bounds reads/writes. Prefer blockDecodeBounded /
 * blockDecodeInternalBounded, which run blockValidateEncoding first. Data from the network, disk or another node must
 * never be passed here.
 */
int32_t blockDecodeInternal(SSDataBlock* pBlock, const char* pData, const char** pEndPos);
int32_t blockDecodeInternalBounded(SSDataBlock* pBlock, const char* pData, size_t dataLen, const char** pEndPos);
int32_t blockIsSingleNullColumnEncoded(const char* pData, size_t dataLen, bool* pIsNull);
/**
 * @warning UNSAFE, not recommended for new code: pData is NOT validated and the length fields inside it are trusted,
 * so a malformed or corrupted buffer causes out-of-bounds reads/writes. Prefer blockDecodeBounded /
 * blockDecodeInternalBounded, which run blockValidateEncoding first. Data from the network, disk or another node must
 * never be passed here.
 */
int32_t blockDecode(SSDataBlock* pBlock, const char* pData, const char** pEndPos);
// Validates one variable-width value in pData[0, remaining) and returns its encoded length.
bool blockDataValidateVariableValue(int8_t type, const char* pData, size_t remaining, size_t* pValueLen);
// Validates one normal encoded block without materializing its columns.
int32_t blockDataValidateEncoding(const char* pData, size_t dataLen);
// Decodes one normal block from pData[0, dataLen). On success, pEndPos, when non-NULL, points to the byte after the
// encoded block; callers retain ownership of pBlock and must release it with blockDataDestroy.
int32_t blockDecodeBounded(SSDataBlock* pBlock, const char* pData, size_t dataLen, const char** pEndPos);

// for debug
int32_t dumpBlockData(SSDataBlock* pDataBlock, const char* flag, char** dumpBuf, const char* taskIdStr, int64_t qId, void *charsetCxt);

int32_t buildSubmitReqFromDataBlock(SSubmitReq2** pReq, const SSDataBlock* pDataBlocks, const STSchema* pTSchema,
                                    int64_t uid, int32_t vgId, tb_uid_t suid);

bool    alreadyAddGroupId(char* ctbName, int64_t groupId);
bool    isAutoTableName(char* ctbName);
int32_t buildCtbNameAddGroupId(const char* stbName, char* ctbName, uint64_t groupId, size_t cap);
int32_t buildCtbNameByGroupId(const char* stbName, uint64_t groupId, char** pName);
int32_t buildCtbNameByGroupIdImpl(const char* stbName, uint64_t groupId, char* pBuf);
int32_t buildSinkDestTableName(char* parTbName, const char* stbFullName, uint64_t gid, bool newSubTableRule,
                               char** dstTableName);

int32_t trimDataBlock(SSDataBlock* pBlock, int32_t totalRows, const bool* pBoolList);
int32_t copyPkVal(SDataBlockInfo* pDst, const SDataBlockInfo* pSrc);

int32_t calcStrBytesByType(int8_t type, char* data);
int64_t blockGetEncodeSizeOfRows(const SSDataBlock* pBlock, int32_t startIndex, int32_t endIndex);
int32_t blockEncodeAsRows(const SSDataBlock* pBlock, char* data, size_t dataLen, int32_t numOfCols, int32_t startIndex,
                          int32_t endIndex, int32_t* pLen);

// Returns the wire size for rows selected from pBlock. pRowIndexes contains
// indexes into pBlock and does not need to be contiguous.
int32_t blockGetEncodeSizeOfSelectedRows(const SSDataBlock* pBlock, const int32_t* pRowIndexes, int32_t numOfRows);

// Returns a safe wire-buffer capacity for selected rows without reading their
// values. The encoded length may be smaller when variable-length values are
// present.
int32_t blockGetEncodeMaxSizeOfSelectedRows(const SSDataBlock* pBlock, int32_t numOfRows, int32_t* pSize);

// Encodes rows selected from pBlock without materializing an intermediate block.
int32_t blockEncodeSelectedRows(const SSDataBlock* pBlock, char* data, size_t dataLen, int32_t numOfCols,
                                const int32_t* pRowIndexes, int32_t numOfRows, int32_t* pLen);
int32_t blockSpecialDecodeLaterPart(SSDataBlock* pBlock, const char* pData, int32_t tsColSlotId, TSKEY start, TSKEY end);
// Decodes rows whose timestamp is within [start, end] from one normal block in pData[0, dataLen).
// pEndPos is optional and has the same meaning as blockDecodeBounded; callers retain ownership of pBlock and must
// release it with blockDataDestroy.
int32_t blockSpecialDecodeLaterPartBounded(SSDataBlock* pBlock, const char* pData, size_t dataLen, int32_t tsColSlotId,
                                           TSKEY start, TSKEY end, const char** pEndPos);
int32_t getStreamBlockTS(SSDataBlock* pBlock, int32_t tsColSlotId, int32_t row, TSKEY* ts);

#ifdef __cplusplus
}
#endif

#endif /*_TD_COMMON_EP_H_*/

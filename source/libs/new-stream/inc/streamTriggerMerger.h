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

#ifndef TDENGINE_STREAM_TRIGGER_MERGER_H
#define TDENGINE_STREAM_TRIGGER_MERGER_H

#ifdef __cplusplus
extern "C" {
#endif

#include "filter.h"
#include "stream.h"
#include "streamWindowChain.h"
#include "tcommon.h"
#include "tlosertree.h"
#include "tobjpool.h"

struct SStreamTriggerTask;
struct SSTimeAlignState;
int32_t stVtableMergerAlignBlock(struct SSTimeAlignState *state, const SArray *slots, uint64_t uid, int32_t tsSlot,
                                 SFilterInfo *filter, SSDataBlock *block, const SArray *sourceTimes,
                                 int32_t timeOffset, SArray *rowOrigins);

// Realtime WAL entries need only the range and version. History scans also track row counts.
typedef struct SSTriggerWalMeta {
  int64_t skey;
  int64_t ekey;
  int64_t ver;
} SSTriggerWalMeta;

typedef struct SSTriggerPresence {
  int32_t refs;
  int32_t bytes;
  TSKEY   times[];
} SSTriggerPresence;

typedef struct SSTriggerMetaData {
  int64_t skey;
  int64_t ekey;
  int64_t ver;
  int64_t nrows;
  const TSKEY *pPresenceTimes;
  int32_t      presenceCount;
  SSTriggerPresence *pPresence;
} SSTriggerMetaData;

typedef struct SSTriggerTableMeta {
  int64_t tbUid;
  int32_t vgId;
  int32_t metaIdx;
  SArray *pMetas;  // SArray<SSTriggerMetaData>
} SSTriggerTableMeta;

typedef enum ETriggerMetaDataMask {
  TRIGGER_META_MASK_SKEY_INACCURATE = BIT_FLAG_MASK(0),
  TRIGGER_META_MASK_EKEY_INACCURATE = BIT_FLAG_MASK(1),
  TRIGGER_META_MASK_DATA_EMPTY = BIT_FLAG_MASK(2),
} ETriggerMetaDataMask;

#define SET_TRIGGER_META_NROW_INACCURATE(pMeta) \
  do {                                          \
    if ((pMeta)->nrows >= 0) {                  \
      (pMeta)->nrows = INT64_MIN;               \
    }                                           \
  } while (0)
#define IS_TRIGGER_META_NROW_INACCURATE(pMeta) ((pMeta)->nrows < 0)

#define SET_TRIGGER_META_SKEY_INACCURATE(pMeta)          \
  do {                                                   \
    SET_TRIGGER_META_NROW_INACCURATE(pMeta);             \
    (pMeta)->nrows |= TRIGGER_META_MASK_SKEY_INACCURATE; \
  } while (0)
#define IS_TRIGGER_META_SKEY_INACCURATE(pMeta) \
  (IS_TRIGGER_META_NROW_INACCURATE(pMeta) && ((pMeta)->nrows & TRIGGER_META_MASK_SKEY_INACCURATE))

#define SET_TRIGGER_META_EKEY_INACCURATE(pMeta)          \
  do {                                                   \
    SET_TRIGGER_META_NROW_INACCURATE(pMeta);             \
    (pMeta)->nrows |= TRIGGER_META_MASK_EKEY_INACCURATE; \
  } while (0)
#define IS_TRIGGER_META_EKEY_INACCURATE(pMeta) \
  (IS_TRIGGER_META_NROW_INACCURATE(pMeta) && ((pMeta)->nrows & TRIGGER_META_MASK_EKEY_INACCURATE))

#define SET_TRIGGER_META_DATA_EMPTY(pMeta)          \
  do {                                              \
    SET_TRIGGER_META_NROW_INACCURATE(pMeta);        \
    (pMeta)->nrows |= TRIGGER_META_MASK_DATA_EMPTY; \
  } while (0)
#define IS_TRIGGER_META_DATA_EMPTY(pMeta) \
  (IS_TRIGGER_META_NROW_INACCURATE(pMeta) && ((pMeta)->nrows & TRIGGER_META_MASK_DATA_EMPTY))

typedef enum ETriggerTimestampSorterMask {
  TRIGGER_TS_SORTER_MASK_SORT_INFO_SET = BIT_FLAG_MASK(0),
  TRIGGER_TS_SORTER_MASK_META_DATA_SET = BIT_FLAG_MASK(1),
  TRIGGER_TS_SORTER_MASK_DATA_MERGER_BUILD = BIT_FLAG_MASK(2),
  TRIGGER_TS_SORTER_MASK_SESS_WIN_BUILD = BIT_FLAG_MASK(3),
} ETriggerTimestampSorterMask;

typedef struct SSTriggerTimestampSorter {
  struct SStreamTriggerTask *pTask;
  int64_t                    flags;  // bitmask of ETriggerTimestampSorterMask

  STimeWindow readRange;
  int64_t     tbUid;
  int32_t     tsSlotId;
  int32_t     pkSlotId;
  bool        windowPresenceOnly;

  SArray *pMetaNodeBuf;
  SArray *pMetaLists;

  SMultiwayMergeTreeInfo *pDataMerger;
  SArray                 *pSessWins;
} SSTriggerTimestampSorter;

#define SET_TRIGGER_TIMESTAMP_SORTER_EMPTY(pSorter) pSorter->readRange.skey = pSorter->readRange.ekey + 1
#define IS_TRIGGER_TIMESTAMP_SORTER_EMPTY(pSorter)  (pSorter->readRange.skey > pSorter->readRange.ekey)

/**
 * @brief Initializes a timestamp sorter for merging and sorting time-series data.
 *
 * @param pSorter The SSTriggerTimestampSorter instance to be initialized
 * @param pTask The SStreamTriggerTask instance that contains the task information
 * @return int32_t Status code indicating success or error
 */
int32_t stTimestampSorterInit(SSTriggerTimestampSorter *pSorter, struct SStreamTriggerTask *pTask);

/**
 * @brief Destroys a timestamp sorter, releasing all allocated resources.
 *
 * @param ptr Pointer to the SSTriggerTimestampSorter instance to be destroyed
 */
void stTimestampSorterDestroy(void *ptr);

/**
 * @brief Resets the timestamp sorter, clearing its state and preparing it for reuse.
 *
 * @param pSorter The SSTriggerTimestampSorter instance to be reset
 */
void stTimestampSorterReset(SSTriggerTimestampSorter *pSorter);

/**
 * @brief Sets the sort information for the timestamp sorter, including table UID and timestamp slot ID.
 *
 * @param pSorter The SSTriggerTimestampSorter instance to set the sort info
 * @param pRange The time range for sorting, containing start and end timestamps
 * @param tbUid The UID of the table to be sorted
 * @param tsSlotId The index of the timestamp column in the data block, starting from 0
 * @param pkSlotId The index of the primary key column in the data block, starting from 0
 * @return int32_t Status code indicating success or error
 */
int32_t stTimestampSorterSetSortInfo(SSTriggerTimestampSorter *pSorter, STimeWindow *pRange, int64_t tbUid,
                                     int32_t tsSlotId, int32_t pkSlotId);

/**
 * @brief Sets metadata for data blocks in the timestamp sorter.
 *
 * @param pSorter The SSTriggerTimestampSorter instance responsible for merging
 * @param pTableMeta metadatas of current table
 * @return int32_t Status code indicating success or error
 */
int32_t stTimestampSorterSetMetaDatas(SSTriggerTimestampSorter *pSorter, SSTriggerTableMeta *pTableMeta);

/**
 * @brief Get next data block from the sorter.
 *
 * @param pSorter The SSTriggerTimestampSorter instance responsible for merging
 * @param ppDataBlock Pointer to store the current data block
 * @param pStartIdx Pointer to store the start row index in the data block
 * @param pEndIdx Pointer to store the end row index in the data block
 * @return int32_t Status code indicating success or error
 */
int32_t stTimestampSorterNextDataBlock(SSTriggerTimestampSorter *pSorter, SSDataBlock **ppDataBlock, int32_t *pStartIdx,
                                       int32_t *pEndIdx);

/**
 * @brief Attempts to forward a specified number of rows on existing data blocks in pSorter.
 * @note It always try to use nrows in metadata to accelerate the process.
 *
 * @param pSorter The SSTriggerTimestampSorter instance responsible for merging
 * @param nrowsToSkip Number of rows to skip
 * @param pSkipped Pointer to store the number of rows actually skipped, could be NULL if not needed
 * @param pLastTs Pointer to store the last timestamp of the skipped rows, could be NULL if not needed
 * @return int32_t Status code indicating success or error
 */
int32_t stTimestampSorterForwardNrows(SSTriggerTimestampSorter *pSorter, int64_t nrowsToSkip, int64_t *pSkipped,
                                      int64_t *pLastTs);

/**
 * @brief Attempts to forward as far as possible until time diff between two consecutive rows larger than gap.
 * @note It always try to use skey/ekey in metadata to accelerate the process.
 *
 * @param pSorter The SSTriggerTimestampSorter instance responsible for merging
 * @param ts The timestamp to start from
 * @param gap The maximum allowed gap between consecutive timestamps
 * @param pLastTs Pointer to store the last timestamp of the skipped rows, could be NULL if not needed
 * @param pNextTs Pointer to store the next timestamp after the extended range, could be NULL if not needed
 * @return int32_t Status code indicating success or error
 */
int32_t stTimestampSorterForwardTs(SSTriggerTimestampSorter *pSorter, int64_t ts, int64_t gap, int64_t *pLastTs,
                                   int64_t *pNextTs);

/**
 * @brief Get the metadata of the next data block to be fetched.
 *
 * @param pSorter The SSTriggerTimestampSorter instance responsible for merging
 * @param ppMeta Pointer to store the metadata of the next data block to be fetched or NULL if no need to fetch more
 * data blocks now
 * @return int32_t Status code indicating success or error
 */
int32_t stTimestampSorterGetMetaToFetch(SSTriggerTimestampSorter *pSorter, SSTriggerMetaData **ppMeta);

/**
 * @brief Binds a fetched data block to the sorter.
 *
 * @param pSorter The SSTriggerTimestampSorter instance responsible for merging
 * @param pDataBlock Pointer to the data block to be bound, set to NULL if successfully bound
 * @return int32_t Status code indicating success or error
 */
int32_t stTimestampSorterBindDataBlock(SSTriggerTimestampSorter *pSorter, SSDataBlock **ppDataBlock);

typedef struct SSTriggerColMatch {
  union {
    col_id_t otbColId;
    col_id_t otbSlotId;
  };
  col_id_t vtbSlotId;
  col_id_t physicalId;   // physical column identity across WAL projection generations
  int32_t  sourceBytes;  // bound width of a flat virtual column
} SSTriggerColMatch;

typedef enum ESTriggerReaderKind {
  STRIGGER_READER_KIND_INTERNAL = 0,
  STRIGGER_READER_KIND_EXTERNAL = 1,
  // Calc-phase data of the same external registry entry must not share the trigger-phase identity:
  // the trigger check of one group can still be pending while another group already requests calc
  // data for the same reader, and slices/metas/ranges are all keyed by this struct. Sharing the key
  // let a SEND_CALC_REQ block overwrite the trigger block other groups still had to consume.
  STRIGGER_READER_KIND_EXTERNAL_CALC = 2,
} ESTriggerReaderKind;

static FORCE_INLINE bool stTriggerReaderKindIsExternal(int8_t readerKind) {
  return readerKind == STRIGGER_READER_KIND_EXTERNAL || readerKind == STRIGGER_READER_KIND_EXTERNAL_CALC;
}

typedef struct SSTriggerReaderDataKey {
  int8_t   readerKind;
  uint8_t  reserved[7];
  uint64_t stableReaderId;
  int64_t  logicalUid;
} SSTriggerReaderDataKey;

static FORCE_INLINE SSTriggerReaderDataKey stTriggerReaderDataKey(int8_t readerKind, uint64_t stableReaderId,
                                                                  int64_t logicalUid) {
  SSTriggerReaderDataKey key = {0};
  key.readerKind = readerKind;
  key.stableReaderId = stableReaderId;
  key.logicalUid = logicalUid;
  return key;
}

typedef struct SSTriggerVirtualTableSliceRef {
  int64_t                 virtualUid;
  int64_t                 virtualGid;
  SSTriggerReaderDataKey readerKey;
} SSTriggerVirtualTableSliceRef;

typedef struct SSTriggerTableColRef {
  SSTriggerReaderDataKey readerKey;
  int64_t otbSuid;
  int64_t otbUid;
  int32_t otbVgId;
  SArray *pColMatches;     // SArray<SSTriggerColMatch>
  SArray *pNewColMatches;  // SArray<SSTriggerColMatch>
} SSTriggerTableColRef;

typedef enum ETriggerVtableMergerMask {
  TRIGGER_VTABLE_MERGER_MASK_MERGE_INFO_SET = BIT_FLAG_MASK(0),
  TRIGGER_VTABLE_MERGER_MASK_META_DATA_SET = BIT_FLAG_MASK(1),
} ETriggerVtableMergerMask;

// One raw buffer is exchanged with a suspended input before its merger can advance.
typedef struct {
  SSDataBlock *spare;
  SSDataBlock *output;
  SArray      *sourceTimes;  // physical timestamp columns indexed by virtual input slot
  SArray      *rowOrigins;   // realtime origins indexed by aligned output row
} SSTriggerAlignBuffers;

typedef struct SSTriggerVtableMerger {
  SSTriggerAlignBuffers      alignBuffers;
  struct SStreamTriggerTask *pTask;
  int64_t                    flags;  // bitmask of ETriggerVtableMergerMask
  SSDataBlock               *pDataBlock;
  SFilterInfo               *pFilter;
  int32_t                    nVirDataCols;  // number of non-pseudo data columns in pDataBlock
  bool                       windowPresenceOnly;

  STimeWindow  readRange;
  SArray      *pReaderInfos;  // SArray<SVtableMergerReaderInfo>
  SArray      *pReaders;      // SArray<SSTriggerTimestampSorter *>
  SSDataBlock *pPseudoCols;   // pseudo columns , could be NULL if no pseudo columns

  SMultiwayMergeTreeInfo *pDataMerger;
} SSTriggerVtableMerger;

#define SET_TRIGGER_VTABLE_MERGER_EMPTY(pMerger) pMerger->readRange.skey = pMerger->readRange.ekey + 1
#define IS_TRIGGER_VTABLE_MERGER_EMPTY(pMerger)  (pMerger->readRange.skey > pMerger->readRange.ekey)

/**
 * @brief Initializes a vtable merger for merging data from original tables.
 *
 * @param pMerger The SSTriggerVtableMerger instance to be initialized
 * @param pTask The SStreamTriggerTask instance that contains the task information
 * @param ppDataBlock Pointer to the data block to store the merged data, each column's colid is incremental
 * @param pFilter Pointer to the filter for the virtual table, can be NULL if no filter is present
 * @return int32_t Status code indicating success or error
 */
int32_t stVtableMergerInit(SSTriggerVtableMerger *pMerger, struct SStreamTriggerTask *pTask, SSDataBlock **ppDataBlock,
                           SFilterInfo **ppFilter, int32_t nVirDataCols);

/**
 * @brief Destroys a vtable merger, releasing all allocated resources.
 *
 * @param ptr Pointer to the SSTriggerVtableMerger instance to be destroyed
 */
void stVtableMergerDestroy(void *ptr);

/**
 * @brief Resets the vtable merger, clearing its state and preparing it for reuse.
 *
 * @param pMerger The SSTriggerVtableMerger instance to be reset
 * @return int32_t Status code indicating success or error
 */
void stVtableMergerReset(SSTriggerVtableMerger *pMerger);

/**
 * @brief Sets the merge information for the vtable merger, including timestamp slot ID, column maps, and filter.
 *
 * @param pMerger The SSTriggerVtableMerger instance to be configured
 * @param pRange The time range for merging, containing start and end timestamps
 * @param pTableColRefs Array of table column references, each containing original and virtual table column mappings
 * @return int32_t Status code indicating success or error
 */
int32_t stVtableMergerSetMergeInfo(SSTriggerVtableMerger *pMerger, STimeWindow *pRange, SArray *pTableColRefs);

int32_t stVtableMergerSetPseudoCols(SSTriggerVtableMerger *pMerger, SSDataBlock **ppDataBlock);

/**
 * @brief Sets metadata for data blocks in the vtable merger.
 *
 * @param pMerger The SSTriggerVtableMerger instance responsible for merging
 * @param pOrigTableMetas Hash<tbUid, SSTriggerTableMeta> metadatas of all original tables
 * @return int32_t Status code indicating success or error
 */
int32_t stVtableMergerSetMetaDatas(SSTriggerVtableMerger *pMerger, SSHashObj *pOrigTableMetas);

/**
 * @brief Gets next data block from the vtable merger.
 *
 * @param pMerger The SSTriggerVtableMerger instance responsible for merging
 * @param ppDataBlock Pointer to store the current data block
 * @param pStartIdx Pointer to store the start row index in the data block
 * @param pEndIdx Pointer to store the end row index in the data block
 * @return int32_t Status code indicating success or error
 */
int32_t stVtableMergerNextDataBlock(SSTriggerVtableMerger *pMerger, SSDataBlock **ppDataBlock);

/**
 * @brief Gets the metadata for the data blocks to be fetched.
 *
 * @param pMerger The SSTriggerVtableMerger instance responsible for merging
 * @param ppMeta Pointer to store the metadata of the next data block to be fetched or NULL if no need to fetch more
 * data blocks now
 * @param ppColRef Pointer to store the column reference for the next data block to be fetched
 * @return int32_t Status code indicating success or error
 */
int32_t stVtableMergerGetMetaToFetch(SSTriggerVtableMerger *pMerger, SSTriggerMetaData **ppMeta,
                                     SSTriggerTableColRef **ppColRef);

/**
 * @brief Binds a fetched data block to the vtable merger.
 *
 * @param pMerger The SSTriggerVtableMerger instance responsible for merging
 * @param ppDataBlock Pointer to the data block to be bound, set to NULL if successfully bound
 * @return int32_t Status code indicating success or error
 */
int32_t stVtableMergerBindDataBlock(SSTriggerVtableMerger *pMerger, SSDataBlock **ppDataBlock);
int32_t stVtableMergerBindDataBatch(SSTriggerVtableMerger *pMerger, SSDataBlock **ppDataBlock, bool done);

typedef struct SSTriggerDataSlice {
  SSDataBlock *pDataBlock;
  int32_t      startIdx;
  int32_t      endIdx;
  void        *pSnapshotCache;
  int64_t      snapshotSourceId;
} SSTriggerDataSlice;

typedef struct SSTriggerNewTimestampSorter {
  struct SStreamTriggerTask *pTask;
  int32_t                    verColBias;

  bool         inUse;
  SSDataBlock *pDataBlock;
  int32_t      tsSlotId;
  int32_t      pkSlotId;
  int32_t                keyTsSlotId;
  SSDataBlock           *pWalInput;
  SSDataBlock           *pMergedRow;
  SSTriggerReaderDataKey readerKey;

  SArray                 *pSliceBuf;    // SArray<SNewTimestampSorterSlice>
  SArray                 *pSliceLists;  // SArray<SNewTimestampSorterSliceList>
  SMultiwayMergeTreeInfo *pDataMerger;
  void                   *pSnapshotSort;
} SSTriggerNewTimestampSorter;

/**
 * @brief Initializes a timestamp sorter for sorting table data.
 *
 * @param pSorter The SSTriggerNewTimestampSorter instance to be initialized
 * @param pTask The SStreamTriggerTask instance that contains the task information
 * @param verColBias The bias to the version column index in the data block
 * @return int32_t Status code indicating success or error
 */
int32_t stNewTimestampSorterInit(SSTriggerNewTimestampSorter *pSorter, struct SStreamTriggerTask *pTask,
                                 int32_t verColBias);

/**
 * @brief Destroys a timestamp sorter, releasing all allocated resources.
 *
 * @param ptr Pointer to the SSTriggerNewTimestampSorter instance to be destroyed
 */
void stNewTimestampSorterDestroy(void *ptr);

/**
 * @brief Resets the timestamp sorter, clearing its state and preparing it for reuse.
 *
 * @param pSorter The SSTriggerNewTimestampSorter instance to be reset
 */
void stNewTimestampSorterReset(SSTriggerNewTimestampSorter *pSorter);

/**
 * @brief Set the table data for the timestamp sorter
 *
 * @param pSorter The SSTriggerNewTimestampSorter instance to set the data
 * @param pReaderKey The source-scoped identity of the reader data
 * @param tsSlotId The index of the timestamp column in the data block, starting from 0
 * @param pkSlotId The index of the primary key column in the data block, starting from 0
 * @param pReadRange The time range for sorting, containing start and end timestamps
 * @param pMetas The metadatas of current table
 * @param pSlice The data slice containing the data block and the range of rows to be considered
 * @param orderedInput Whether rows older than the accepted version frontier must be skipped
 * @return int32_t Status code indicating success or error
 */
int32_t stNewTimestampSorterSetData(SSTriggerNewTimestampSorter *pSorter,
                                    const SSTriggerReaderDataKey *pReaderKey, int32_t tsSlotId, int32_t pkSlotId,
                                    STimeWindow *pReadRange, SObjList *pMetas, SSTriggerDataSlice *pSlice, bool orderedInput);

/**
 * @brief Get next data block from the sorter.
 *
 * @param pSorter The SSTriggerNewTimestampSorter instance responsible for merging
 * @param ppDataBlock Pointer to store the current data block
 * @param pStartIdx Pointer to store the start row index in the data block
 * @param pEndIdx Pointer to store the end row index in the data block
 * @return int32_t Status code indicating success or error
 */
int32_t stNewTimestampSorterNextDataBlock(SSTriggerNewTimestampSorter *pSorter, SSDataBlock **ppDataBlock,
                                          int32_t *pStartIdx, int32_t *pEndIdx);

typedef struct SSTriggerVtableRowOrigin {
  SSTriggerReaderDataKey readerKey;
  int64_t                version;
  int32_t                vgId;
  int32_t                rowIndex;
} SSTriggerVtableRowOrigin;

typedef struct SSTriggerNewVtableMerger {
  SSTriggerAlignBuffers      alignBuffers;
  struct SStreamTriggerTask *pTask;
  SSDataBlock               *pDataBlock;
  bool                      *pIsPseudoCol;  // whether the column is pseudo column, could be NULL if no pseudo columns
  SFilterInfo               *pFilter;

  bool         inUse;
  bool         timeAlignTrigger;
  SSDataBlock *pPseudoColValues;  // value of pseudo columns, could be NULL if no pseudo columns
  int32_t      tsSlotId;
  bool         trackRowOrigins;
  SArray      *pRowOrigins;  // SArray<SSTriggerVtableRowOrigin>, aligned with the filtered output block

  int32_t                 nReaders;
  SArray                 *pReaderInfos;  // SArray<SNewVtableMergerReaderInfo>
  SMultiwayMergeTreeInfo *pDataMerger;
} SSTriggerNewVtableMerger;

// Borrowed input descriptors; each layout generation keeps its own column mapping.
typedef struct SSTriggerVtableSource {
  SSTriggerReaderDataKey readerKey;
  SSTriggerTableColRef  *pColRef;
  SSTriggerDataSlice     slice;
  SObjList              *pMetas;
  int64_t                generation;
} SSTriggerVtableSource;

struct SSTriggerRealtimeGroup;
struct SSTriggerVirtTableInfo;
// Inspect the first eligible timestamp with the same source sorters as the body.
int32_t stVtableMergerFirstInputTs(struct SSTriggerRealtimeGroup *group, const struct SSTriggerVirtTableInfo *table,
                                   SObjList *tableRefs, bool ordered, int64_t *first, bool *found);

int32_t stNewVtableMergerSetSources(SSTriggerNewVtableMerger *pMerger, int64_t vtbUid, int32_t tsSlotId,
                                    int32_t pkSlotId, STimeWindow *pReadRange, SArray *pSources, bool orderedInput);

/**
 * @brief Initializes a vtable merger for merging data from original tables.
 *
 * @param pMerger The SSTriggerNewVtableMerger instance to be initialized
 * @param pTask The SStreamTriggerTask instance that contains the task information
 * @param pDataBlock Pointer to the data block to store the merged data, each column's colid is incremental
 * @param pIsPseudoCol Array indicating which columns are pseudo columns, can be NULL if no pseudo columns
 * @param pFilter Pointer to the filter for the virtual table, can be NULL if no filter is present
 * @return int32_t Status code indicating success or error
 */
int32_t stNewVtableMergerInit(SSTriggerNewVtableMerger *pMerger, struct SStreamTriggerTask *pTask,
                              SSDataBlock *pDataBlock, bool *pIsPseudoCol, SNode *pFilter);

bool stNewVtableMergerNeedPseudoCols(SSTriggerNewVtableMerger *pMerger);

/**
 * @brief Destroys a vtable merger, releasing all allocated resources.
 *
 * @param ptr Pointer to the SSTriggerNewVtableMerger instance to be destroyed
 */
void stNewVtableMergerDestroy(void *ptr);

/**
 * @brief Resets the vtable merger, clearing its state and preparing it for reuse.
 *
 * @param pMerger The SSTriggerNewVtableMerger instance to be reset
 * @return int32_t Status code indicating success or error
 */
void stNewVtableMergerReset(SSTriggerNewVtableMerger *pMerger);

/**
 * @brief Set the data for the vtable merger
 *
 * @param pMerger The SSTriggerNewVtableMerger instance responsible for merging
 * @param vtbUid The UID of the virtual table
 * @param tsSlotId The index of the timestamp column in the data block, starting from 0
 * @param pkSlotId The index of the primary key column in the data block, starting from 0
 * @param pReadRange The time range for sorting, containing start and end timestamps
 * @param pTableUids List of original table UIDs involved in the merge
 * @param pTableColRefs Array of table column references, each containing original and virtual table column mappings
 * @param pMetas The metadatas of all original tables
 * @param pSlices The hash map from original table uid to its data slice
 * @param pReaderConsumedEkeys Optional per-EXT-reader consumed ekey map (may be NULL). For external
 *        trigger readers the row floor is the consumed ekey + 1 instead of pReadRange->skey, so a
 *        reader that has not yet delivered past the group threshold is not clipped by it.
 * @param orderedInput Whether each source must skip rows older than its accepted version frontier
 * @return int32_t
 */
int32_t stNewVtableMergerSetData(SSTriggerNewVtableMerger *pMerger, int64_t vtbUid, int32_t tsSlotId, int32_t pkSlotId,
                                 STimeWindow *pReadRange, SObjList *pTableUids, SArray *pTableColRefs,
                                 SSHashObj *pMetas, SSHashObj *pSlices, SSHashObj *pReaderConsumedEkeys,
                                 bool orderedInput);

/**
 * @brief Gets next data block from the vtable merger.
 *
 * @param pMerger The SSTriggerNewVtableMerger instance responsible for merging
 * @param ppDataBlock Pointer to store the current data block
 * @param pStartIdx Pointer to store the start row index in the data block
 * @param pEndIdx Pointer to store the end row index in the data block
 * @return int32_t Status code indicating success or error
 */
int32_t stNewVtableMergerNextDataBlock(SSTriggerNewVtableMerger *pMerger, SSDataBlock **ppDataBlock, int32_t *pStartIdx,
                                       int32_t *pEndIdx);

typedef struct SStreamTriggerPeerMerger SStreamTriggerPeerMerger;

typedef enum {
  STREAM_TRIGGER_PEER_SOURCE_ROW = 0,
  STREAM_TRIGGER_PEER_SOURCE_NEED_INPUT,
  STREAM_TRIGGER_PEER_SOURCE_EOF,
} EStreamTriggerPeerSourceStatus;

typedef enum {
  STREAM_TRIGGER_PEER_GROUP_READY = 0,
  STREAM_TRIGGER_PEER_GROUP_NEED_INPUT,
  STREAM_TRIGGER_PEER_GROUP_EOF,
} EStreamTriggerPeerGroupStatus;

typedef struct {
  SWindowChainRowRef row;
  TSKEY              eventTs;
} SStreamTriggerPeerHead;

typedef int32_t (*FStreamTriggerPeerSourcePeek)(void *pSource, SStreamTriggerPeerHead *pHead,
                                                EStreamTriggerPeerSourceStatus *pStatus);
typedef void (*FStreamTriggerPeerSourceConsume)(void *pSource);

typedef struct {
  FStreamTriggerPeerSourcePeek    peek;
  FStreamTriggerPeerSourceConsume consume;
} SStreamTriggerPeerSourceOps;

int32_t stTriggerMergerPeerCreate(int64_t gid, SStreamTriggerPeerMerger **ppMerger);
void    stTriggerMergerPeerReset(SStreamTriggerPeerMerger *pMerger, int64_t gid);
int32_t stTriggerMergerPeerAddSource(SStreamTriggerPeerMerger *pMerger, int64_t tableUid,
                                     const SStreamTriggerPeerSourceOps *pOps, void *pSource);
int32_t stTriggerMergerNextPeerGroup(SStreamTriggerPeerMerger *pMerger, EStreamTriggerPeerGroupStatus *pStatus,
                                     int32_t *pNeedSourceIndex, const SWindowChainPeerGroup **ppGroup);
int32_t stTriggerMergerPeerRetryOutstanding(SStreamTriggerPeerMerger *pMerger);
void    stTriggerMergerPeerDestroy(SStreamTriggerPeerMerger **ppMerger);

#ifdef __cplusplus
}
#endif

#endif  // TDENGINE_STREAM_TRIGGER_MERGER_H
